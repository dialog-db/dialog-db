//! Lowering: a rule about syntax, as its author writes it, made the
//! ordinary `deduce` rules the engine evaluates.
//!
//! An author reads a form by a pattern after a backtick and concludes
//! forms by templates after one:
//!
//! ```clj
//! (deduce (?f :app.do/assert* ?fact)
//!   (?f :syntax/form `(app/do {:effect #{(assert ?fact) ... ?others} ... ?keys})))
//! ```
//!
//! Nothing in it says how a form is kept. A form is kept as facts of
//! its entity: the word it applies, under [`OPERATOR`], the value its
//! tree is kept as ([`Syntax::value`]), under [`VALUE`], and the name of
//! each of its named parts, under [`KEY`]. Lowering
//! writes the pattern as what it says of that value:
//!
//! - the word the pattern applies is a premise of its own, read by the
//!   index, so that a rule looks at the forms of its word alone;
//! - the parts of the form are a pattern over the value, a record for a
//!   node, a list for its parts in order;
//! - a member of a set, and an entry of a map, is a premise of the
//!   engine's `collection/member` over the entries the value keeps;
//! - a template is the value its form is kept as, built from what the
//!   premises bind.
//!
//! What a rule concludes about a form by one of the notation's own
//! relations ([`Conclusion`]) is concluded with the name of the rule,
//! `{:rule "name" :is value}`, so that what two rules conclude can be
//! told from what one rule concludes twice.
//!
//! What cannot be said so yet is refused, naming what it is and saying
//! that it is not yet supported on the engine. Nothing is lowered to a
//! rule that means something else.

use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::Value;

use crate::Error;
use crate::pattern::REST;
use crate::phase::{self, Core, Kind};
use crate::primitive::{QUASIQUOTE, QUOTE};
use crate::syntax::{Parameters, Syntax};

/// The relation an author reads the form a rule is about by.
pub const FORM: &str = "syntax/form";

/// The relation the word a form applies is kept under, as text.
pub const OPERATOR: &str = "syntax-form/operator";

/// The relation the value a form's tree is kept as is kept under.
pub const VALUE: &str = "syntax-form/value";

/// The relation each name of a named part of a form is kept under, as
/// text: `(app/do {:effect … :when …})` has the keys `effect` and
/// `when`. A rule that takes a form which leaves a key out says so by
/// it, since the engine negates one premise and a pattern over the value
/// is several.
pub const KEY: &str = "syntax-form/key*";

/// The attribute the facts of [`KEY`] are kept under.
pub const KEY_ATTRIBUTE: &str = "syntax.form/key";

/// The layer the facts of a form are held in while the rules are asked
/// about it: a store in memory, read as the session's own layer.
pub const LAYER: &str = "session";

/// The attribute the facts of [`OPERATOR`] are kept under.
pub const OPERATOR_ATTRIBUTE: &str = "syntax.form/operator";

/// The attribute the facts of [`VALUE`] are kept under.
pub const VALUE_ATTRIBUTE: &str = "syntax.form/value";

/// The claims of the relations the lowered rules read and conclude: a
/// form's two facts, and what a rule concludes about a form, each with
/// the name of the rule that concluded it.
pub const CLAIMS: &str = r#"
(claim (:syntax-form/operator text) :syntax.form/operator)
(claim (:syntax-form/value any) :syntax.form/value)
(claim (:syntax-form/key* text) :syntax.form/key)
(claim (:syntax-rule/expansion* any) :syntax.rule/expansion)
(claim (:syntax-rule/claim* any) :syntax.rule/claim)
(claim (:syntax-rule/induction* any) :syntax.rule/induction)
(claim (:syntax-rule/deduction* any) :syntax.rule/deduction)
(claim (:syntax-rule/error* any) :syntax.rule/error)
(claim (:syntax-rule/warning* any) :syntax.rule/warning)
"#;

/// How the pattern a rule reads a form by is lowered.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Way {
    /// As patterns of the engine over the value the form is kept as,
    /// with a `collection/member` for a member of a set. What cannot be
    /// said so is refused.
    #[default]
    Patterns,
    /// As one premise asking `syntax/match`, the notation's matcher
    /// ([`super::formula`]), with the pattern as a constant; a template
    /// is filled by `syntax/fill`. The engine sees neither.
    Formula,
}

impl Way {
    /// Both ways.
    pub const ALL: [Way; 2] = [Way::Patterns, Way::Formula];

    /// The way as a word.
    pub fn word(self) -> &'static str {
        match self {
            Way::Patterns => "patterns",
            Way::Formula => "formula",
        }
    }
}

/// What a rule about syntax may conclude about a form by a relation of
/// the notation's own.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Conclusion {
    /// `(?f :syntax/expansion `form)`: the form compiled in its place,
    /// which may be a form a rule takes again.
    Expansion,
    /// `(?f :syntax/claim* `(claim …))`: a claim the form stands for.
    Claim,
    /// `(?f :syntax/induction* `(induce …))`: an induction it stands for.
    Induction,
    /// `(?f :syntax/deduction* `(deduce …))`: a deduction it stands for.
    Deduction,
    /// `(?f :syntax/error* "why")`: the form is refused.
    Error,
    /// `(?f :syntax/warning* "what")`: said of the form, which stands.
    Warning,
}

impl Conclusion {
    /// Every conclusion, in the order the forms a form stands for are
    /// given in: its claims, its inductions, then its deductions.
    pub const ALL: [Conclusion; 6] = [
        Conclusion::Expansion,
        Conclusion::Claim,
        Conclusion::Induction,
        Conclusion::Deduction,
        Conclusion::Error,
        Conclusion::Warning,
    ];

    /// The relation an author concludes it by.
    pub fn written(self) -> &'static str {
        match self {
            Conclusion::Expansion => "syntax/expansion",
            Conclusion::Claim => "syntax/claim*",
            Conclusion::Induction => "syntax/induction*",
            Conclusion::Deduction => "syntax/deduction*",
            Conclusion::Error => "syntax/error*",
            Conclusion::Warning => "syntax/warning*",
        }
    }

    /// The relation a lowered rule concludes it by, with the rule's name.
    pub fn concluded(self) -> &'static str {
        match self {
            Conclusion::Expansion => "syntax-rule/expansion*",
            Conclusion::Claim => "syntax-rule/claim*",
            Conclusion::Induction => "syntax-rule/induction*",
            Conclusion::Deduction => "syntax-rule/deduction*",
            Conclusion::Error => "syntax-rule/error*",
            Conclusion::Warning => "syntax-rule/warning*",
        }
    }

    /// The conclusion an author's relation `label` is.
    fn of(label: &str) -> Option<Conclusion> {
        Conclusion::ALL
            .into_iter()
            .find(|conclusion| conclusion.written() == label)
    }
}

/// The relation today's rules about syntax conclude an expansion by,
/// one rewrite a rule. A rule on the engine concludes one form in the
/// form's place, by [`Conclusion::Expansion`].
const REWRITE: &str = "syntax/expansion*";

/// How many keys of a pattern may be left out of a form, each doubling
/// the rules the pattern lowers to.
const OPTIONAL: usize = 3;

/// The words a premise gathers the values of a relation by.
const FOLDS: [&str; 2] = ["distinct", "count"];

/// A refusal of what the lowering cannot say yet.
fn unsupported(what: impl std::fmt::Display) -> Error {
    Error::Refused(format!("{what} is not yet supported on the engine"))
}

/// The refusal of a conclusion that is no fact of a form.
fn refusal(conclusion: &Syntax) -> Error {
    unsupported(format!(
        "{conclusion}: a conclusion that is no fact of a form (a refusal is concluded as \
         `(?f :syntax/error* \"why\")`)"
    ))
}

/// The refusal of a conclusion by the relation of today's rewrites.
fn rewrite(conclusion: &Syntax) -> Error {
    unsupported(format!(
        "{conclusion}: `:{REWRITE}`, a rewrite concluded once a rule (a rule on the engine \
         concludes the one form compiled in the form's place by `:syntax/expansion`, and \
         several forms a rule by a relation of a result, `:syntax/induction*`),"
    ))
}

/// Whether `node` is `...`, which stands before what takes the parts
/// not named.
fn dots(node: &Syntax) -> bool {
    matches!(node, Syntax::Reference(name) if name == REST)
}

/// The syntax a backtick holds; `None` for anything else.
fn held(part: &Syntax) -> Option<&Syntax> {
    let operand = part
        .operand()
        .filter(|_| part.applies() == Some(QUASIQUOTE))?;
    match operand.items.as_slice() {
        [tree] if operand.terms.is_empty() => Some(tree),
        _ => None,
    }
}

/// Whether a backtick stands anywhere in `node`.
fn quoted(node: &Syntax) -> bool {
    match node {
        Syntax::Application(operator, operand) => {
            node.applies() == Some(QUASIQUOTE)
                || quoted(operator)
                || operand.items.iter().any(quoted)
                || operand.terms.values().any(quoted)
        }
        Syntax::Map(entries) => entries
            .iter()
            .any(|(key, value)| quoted(key) || quoted(value)),
        Syntax::Tuple(items) => items.iter().any(quoted),
        _ => false,
    }
}

/// Whether `node` says one tree: no variable takes a part of it, and no
/// `...` takes several. A blank of a template is the blank it writes.
fn fixed(node: &Syntax, blank: bool) -> bool {
    match node {
        Syntax::Variable(_) => false,
        Syntax::Blank => blank,
        Syntax::Reference(name) => name != REST,
        Syntax::Constant(_) => true,
        Syntax::Application(operator, operand) => {
            fixed(operator, blank)
                && operand.items.iter().all(|item| fixed(item, blank))
                && operand.terms.values().all(|term| fixed(term, blank))
        }
        Syntax::Map(entries) => entries
            .iter()
            .all(|(key, value)| fixed(key, blank) && fixed(value, blank)),
        Syntax::Tuple(items) => items.iter().all(|item| fixed(item, blank)),
    }
}

/// `'tree`: the value `tree` is kept as, a constant.
fn quote(tree: &Syntax) -> Syntax {
    phase::apply(QUOTE, vec![tree.clone()])
}

/// `tree` as its text, a constant: how a pattern and a template are
/// given to the notation's matcher and filler. The value a tree is kept
/// as keeps a set's members in an order of its own, and a pattern says
/// which of a set's members follows `...` by where it is written.
fn written(tree: &Syntax) -> Syntax {
    Syntax::Constant(Value::String(tree.to_string()))
}

/// A record of `fields`, and what takes the fields it does not name.
fn record(fields: Vec<(&str, Syntax)>, rest: Option<Syntax>) -> Syntax {
    let mut entries: Vec<(Syntax, Syntax)> = fields
        .into_iter()
        .map(|(name, value)| (phase::member_key(name), value))
        .collect();
    if let Some(rest) = rest {
        entries.push((Syntax::Reference(REST.into()), rest));
    }
    Syntax::Map(entries)
}

/// The record a node of `kind` is kept as, with `fields`: every field
/// the node has, so that the record is the same pattern where a record
/// is read open, in a fact, and where it is read whole, in what a
/// formula gives.
fn kept(kind: &str, mut fields: Vec<(&str, Syntax)>) -> Syntax {
    fields.push(("type", phase::keyword(kind)));
    record(fields, None)
}

/// The list of `items`, and what takes the items after them.
fn list(mut items: Vec<Syntax>, rest: Option<Syntax>) -> Syntax {
    if let Some(rest) = rest {
        items.push(Syntax::Reference(REST.into()));
        items.push(rest);
    }
    Syntax::Tuple(items)
}

/// `(subject :relation value)`.
fn fact(subject: &Syntax, relation: &str, value: Syntax) -> Syntax {
    Syntax::Application(
        Box::new(subject.clone()),
        Parameters {
            items: vec![phase::keyword(relation), value],
            terms: Default::default(),
        },
    )
}

/// The members of a set or the parts of a list as a pattern and a
/// template read them: the parts before `...`, and what follows it,
/// `Some(None)` where nothing does.
struct Run<'a> {
    before: Vec<&'a Syntax>,
    rest: Option<Option<&'a Syntax>>,
}

/// `parts` as a run. `...` stands last but for what takes the parts not
/// named.
fn run<'a>(parts: Vec<&'a Syntax>, of: &Syntax) -> Result<Run<'a>, Error> {
    match parts.iter().position(|part| dots(part)) {
        None => Ok(Run {
            before: parts,
            rest: None,
        }),
        Some(at) if at + 2 >= parts.len() => Ok(Run {
            rest: Some(parts.get(at + 1).copied()),
            before: parts[..at].to_vec(),
        }),
        Some(_) => Err(unsupported(format!(
            "{of}: a part written after `... rest`"
        ))),
    }
}

/// The struct of a call written as one struct of field names that says
/// `...`, `(app/do {:effect ?e ... ?keys})`: the reader leaves it a
/// struct, and it says the named parts of a call, as the reader makes
/// of a struct that says no `...`.
fn struct_call(operand: &Parameters) -> Option<&[(Syntax, Syntax)]> {
    let ([fields @ Syntax::Map(entries)], true) =
        (operand.items.as_slice(), operand.terms.is_empty())
    else {
        return None;
    };
    (!crate::select::is_set(fields)
        && !entries.is_empty()
        && entries
            .iter()
            .all(|(key, _)| matches!(key, Syntax::Reference(name) if !name.is_empty())))
    .then_some(entries.as_slice())
}

/// Whether `node` is a set or a list that says only `... rest`: what a
/// key left out of a form matches, binding nothing.
fn all_rest(node: &Syntax) -> Option<Option<&Syntax>> {
    let parts: Vec<&Syntax> = match node {
        Syntax::Map(entries) if crate::select::is_set(node) => {
            entries.iter().map(|(_, member)| member).collect()
        }
        Syntax::Tuple(items) => items.iter().collect(),
        _ => return None,
    };
    match parts.as_slice() {
        [first] if dots(first) => Some(None),
        [first, rest] if dots(first) => Some(Some(rest)),
        _ => None,
    }
}

/// What a variable holds, by where a pattern or a premise binds it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Holds {
    /// One form.
    Form,
    /// The parts of a call or of a list after the ones named: a list of
    /// forms.
    Items,
    /// The named parts of a call a struct does not name: a record of
    /// forms.
    Terms,
    /// Every entry of a set or a map, as its value keeps them.
    Entries,
    /// The set a premise gathers, `(distinct ?x)`.
    Gathered,
    /// What a premise that is no pattern binds.
    Other,
}

/// What an author's rule says, before any of it is lowered.
#[derive(Clone, Debug)]
pub(super) struct Read {
    /// The core form the rule is.
    core: Core,
    /// What the rule is called.
    pub(super) name: String,
    /// The relations it concludes, as written.
    pub(super) concludes: Vec<String>,
    /// Whether a premise of it gathers values.
    pub(super) folds: bool,
}

/// The rules about syntax of one text, read together: a premise that
/// reads a relation is lowered by which of the rules conclude it.
#[derive(Clone, Debug, Default)]
pub(super) struct Survey {
    /// Each relation a rule concludes, with whether a rule that gathers
    /// concludes it, and whether one that does not.
    concluded: BTreeMap<String, (bool, bool)>,
}

impl Survey {
    /// What `rules` conclude.
    pub(super) fn of(rules: &[Read]) -> Survey {
        let mut concluded: BTreeMap<String, (bool, bool)> = BTreeMap::new();
        for rule in rules {
            for relation in &rule.concludes {
                let entry = concluded.entry(relation.clone()).or_default();
                entry.0 |= rule.folds;
                entry.1 |= !rule.folds;
            }
        }
        Survey { concluded }
    }
}

/// The rule about syntax `form` is, read.
pub(super) fn read(form: &Syntax, prelude: &phase::Rules) -> Result<Read, Error> {
    let core = match Core::read(form).map_err(|(_, error)| error)? {
        Some(core) => core,
        // Written with its head first, it is the core form the
        // prelude's rule for `deduce` makes of it.
        // One of today's rules about syntax is not rewritten by the
        // prelude: it says what a rule on the engine says otherwise.
        None if phase::Rule::is(form) => return Err(rewrite(form)),
        None if form.applies() == Some(Kind::Deduce.word()) => {
            if let Some(head) = form.operand().and_then(|operand| operand.items.first())
                && head.applies() == Some("refusal")
            {
                return Err(refusal(head));
            }
            let steps = prelude.steps(form).map_err(|(_, error)| error)?;
            let made = steps.last().map(|step| &step.form).unwrap_or(form);
            Core::read(made)
                .map_err(|(_, error)| error)?
                .ok_or_else(|| Error::Refused(format!("{form} is no rule")))?
        }
        None => return Err(Error::Refused(format!("{form} is no rule about syntax"))),
    };
    if core.kind != Kind::Deduce {
        return Err(Error::Refused(format!(
            "{form} is no rule about syntax: a rule about syntax is a `deduce`"
        )));
    }
    let mut concludes = Vec::new();
    for member in &core.assert {
        let Some((_, relation, _)) = phase::fact_parts(&member.form) else {
            return Err(refusal(&member.form));
        };
        let Some(label) = relation.as_label() else {
            return Err(unsupported(format!(
                "{}: a conclusion whose relation is not written out",
                member.form
            )));
        };
        concludes.push(label.to_string());
    }
    // A premise that gathers, and a conclusion that does.
    let folds = core
        .when
        .iter()
        .chain(&core.assert)
        .any(|member| folded(&member.form).is_some());
    let name = match core.key("name") {
        Some(name) => match (name.as_label(), name) {
            (Some(label), _) => label.to_string(),
            (None, Syntax::Constant(Value::String(text))) => text.clone(),
            (None, other) => other.to_string(),
        },
        // A rule with no name is called by what it concludes and the
        // reference of its form, so that two of them are told apart.
        None => {
            let entity = form.entity()?.to_string();
            let short: String = entity.chars().rev().take(6).collect();
            format!(
                "{}#{}",
                concludes.first().map(String::as_str).unwrap_or("rule"),
                short.chars().rev().collect::<String>()
            )
        }
    };
    Ok(Read {
        core,
        name,
        concludes,
        folds,
    })
}

/// The variable a premise gathers into, `?x` of `(?f :rel (distinct
/// ?x))`, and the word it gathers by; `None` for a premise that gathers
/// nothing.
fn folded(premise: &Syntax) -> Option<(&'static str, Option<&str>)> {
    let (_, _, value) = phase::fact_parts(premise)?;
    let word = FOLDS
        .into_iter()
        .find(|word| value.applies() == Some(*word))?;
    let into = match premise.operand()?.items.get(1)?.operand()?.items.as_slice() {
        [Syntax::Variable(name)] => Some(name.as_str()),
        _ => None,
    };
    Some((word, into))
}

/// A rule about syntax, lowered.
#[derive(Clone, Debug)]
pub struct Lowered {
    /// What the rule is called: what a conclusion of it carries.
    pub name: String,
    /// The words its patterns apply: a form of another word is none of
    /// the rule's.
    pub words: Vec<String>,
    /// What it concludes about a form by the notation's own relations.
    pub concludes: Vec<Conclusion>,
    /// The ordinary rules it is, each a `deduce` the notation checks and
    /// compiles as any rule.
    pub rules: Vec<Syntax>,
}

impl Lowered {
    /// The rules it is, as text.
    pub fn text(&self) -> String {
        self.rules
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("\n")
    }
}

/// The rule about syntax `form` is, lowered on its own: a relation it
/// reads is taken to be concluded by no rule that gathers.
pub fn lower(form: &Syntax) -> Result<Lowered, Error> {
    lower_by(form, Way::Patterns)
}

/// [`lower`], the patterns lowered in `way`.
pub fn lower_by(form: &Syntax, way: Way) -> Result<Lowered, Error> {
    let read = read(form, &phase::Rules::prelude())?;
    lowered(&read, &Survey::of(std::slice::from_ref(&read)), way)
}

/// `rule` lowered, among the rules `survey` read.
pub(super) fn lowered(rule: &Read, survey: &Survey, way: Way) -> Result<Lowered, Error> {
    let mut words = Vec::new();
    let mut concludes = Vec::new();
    let mut rules = Vec::new();
    let variants = match way {
        Way::Patterns => variants(&rule.core)?,
        // The matcher takes a key left out of a form itself.
        Way::Formula => vec![Variant {
            core: rule.core.clone(),
            absent: Vec::new(),
        }],
    };
    for variant in variants {
        let mut lowering = Lowering::of(&variant.core, way);
        let made = lowering.rule(&variant, &rule.name, survey)?;
        for word in lowering.words {
            if !words.contains(&word) {
                words.push(word);
            }
        }
        for conclusion in lowering.concludes {
            if !concludes.contains(&conclusion) {
                concludes.push(conclusion);
            }
        }
        rules.extend(made);
    }
    Ok(Lowered {
        name: rule.name.clone(),
        words,
        concludes,
        rules,
    })
}

/// A rule with each key its pattern may find left out either named or
/// left out.
struct Variant {
    core: Core,
    /// For each key left out, the form it is left out of and the key:
    /// the rule takes no form that has it.
    absent: Vec<(Syntax, String)>,
}

/// The pattern a premise reads a form by, `(?f :syntax/form `pattern)`,
/// with the form's variable.
fn form_premise(premise: &Syntax) -> Option<(&Syntax, &Syntax)> {
    let (subject, relation, _) = phase::fact_parts(premise)?;
    if relation.as_label() != Some(FORM) {
        return None;
    }
    Some((subject?, premise.operand()?.items.get(1)?))
}

/// `rule` once for each choice of the keys its patterns may find left
/// out of a form. A key whose pattern is a set or a list that says only
/// `... rest` matches a form that leaves the key out, binding nothing:
/// the rule is lowered once with the key named and once without it,
/// where `rest` is nothing.
fn variants(rule: &Core) -> Result<Vec<Variant>, Error> {
    // Each key that may be left out: the premise it is in, the key and
    // the variable that takes its members.
    let mut optional: Vec<(usize, String, Option<String>)> = Vec::new();
    for (at, member) in rule.when.iter().enumerate() {
        let Some((_, value)) = form_premise(&member.form) else {
            continue;
        };
        let Some(Syntax::Application(_, operand)) = held(value) else {
            continue;
        };
        // The keys are those of a struct that says `...`, or the named
        // parts the reader makes of one that says none.
        let fields: Vec<(&str, &Syntax)> = match struct_call(operand) {
            Some(fields) => fields
                .iter()
                .filter_map(|(key, pattern)| match key {
                    Syntax::Reference(key) => Some((key.as_str(), pattern)),
                    _ => None,
                })
                .collect(),
            None => operand
                .terms
                .iter()
                .map(|(key, pattern)| (key.as_str(), pattern))
                .collect(),
        };
        for (key, pattern) in fields {
            let Some(rest) = all_rest(pattern) else {
                continue;
            };
            let rest = match rest {
                Some(Syntax::Variable(name)) => Some(name.clone()),
                Some(Syntax::Blank) | None => None,
                Some(other) => {
                    return Err(unsupported(format!(
                        "{pattern}: `... {other}`, a pattern each part not named is to match,"
                    )));
                }
            };
            optional.push((at, key.to_string(), rest));
        }
    }
    if optional.len() > OPTIONAL {
        return Err(unsupported(format!(
            "a rule whose patterns may find more than {OPTIONAL} keys left out of a form \
             ({} here)",
            optional.len()
        )));
    }
    let mut made = Vec::new();
    for choice in 0..(1usize << optional.len()) {
        let mut core = rule.clone();
        let mut absent = Vec::new();
        for (bit, (at, key, rest)) in optional.iter().enumerate() {
            if choice & (1 << bit) == 0 {
                continue;
            }
            let (subject, _) = form_premise(&rule.when[*at].form).expect("a form premise");
            absent.push((subject.clone(), key.clone()));
            // The key is taken out of the pattern.
            let premise = &mut core.when[*at].form;
            if let Some(Syntax::Application(_, operand)) = premise
                .operand_mut()
                .and_then(|operand| operand.items.get_mut(1))
                .and_then(|value| value.operand_mut())
                .and_then(|quasi| quasi.items.first_mut())
            {
                operand.terms.remove(key);
                if let [Syntax::Map(entries)] = operand.items.as_mut_slice() {
                    entries.retain(
                        |(name, _)| !matches!(name, Syntax::Reference(name) if name == key),
                    );
                }
            }
            // What took its members is nothing, wherever a template
            // writes it as the parts not named.
            if let Some(rest) = rest {
                for (index, member) in core.when.iter().enumerate() {
                    if index != *at && names(&member.form, rest) {
                        return Err(unsupported(format!(
                            "{}: ?{rest}, the members of a key a form may leave out, read by \
                             a premise",
                            member.form
                        )));
                    }
                }
                if let Some(member) = core.unless.iter().find(|member| names(&member.form, rest)) {
                    return Err(unsupported(format!(
                        "{}: ?{rest}, the members of a key a form may leave out, read under \
                         `unless`",
                        member.form
                    )));
                }
                for member in &mut core.assert {
                    member.form = emptied(&member.form, rest);
                    if names(&member.form, rest) {
                        return Err(unsupported(format!(
                            "{}: ?{rest}, the members of a key a form may leave out, written \
                             where it is not the parts after `...`",
                            member.form
                        )));
                    }
                }
            }
        }
        made.push(Variant { core, absent });
    }
    Ok(made)
}

/// Whether `node` names the variable `name`.
fn names(node: &Syntax, name: &str) -> bool {
    let mut held = Vec::new();
    node.variables(&mut held);
    held.iter().any(|held| held == name)
}

/// `node` with `... ?name` taken out of every set, list and call that
/// writes it: what a template says where `name` holds nothing. A set
/// left with no member is the empty set.
fn emptied(node: &Syntax, name: &str) -> Syntax {
    let taken = |parts: Vec<Syntax>| -> Vec<Syntax> {
        let mut kept = Vec::with_capacity(parts.len());
        let mut parts = parts.into_iter().peekable();
        while let Some(part) = parts.next() {
            if dots(&part) && matches!(parts.peek(), Some(Syntax::Variable(next)) if next == name) {
                parts.next();
                continue;
            }
            kept.push(emptied(&part, name));
        }
        kept
    };
    match node {
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(emptied(operator, name)),
            Parameters {
                items: taken(operand.items.clone()),
                terms: operand
                    .terms
                    .iter()
                    .map(|(label, term)| (label.clone(), emptied(term, name)))
                    .collect(),
            },
        ),
        Syntax::Map(entries) if crate::select::is_set(node) => phase::set(taken(
            entries.iter().map(|(_, member)| member.clone()).collect(),
        )),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .filter(|(key, value)| {
                    !(dots(key) && matches!(value, Syntax::Variable(rest) if rest == name))
                })
                .map(|(key, value)| (emptied(key, name), emptied(value, name)))
                .collect(),
        ),
        Syntax::Tuple(items) => Syntax::Tuple(taken(items.clone())),
        other => other.clone(),
    }
}

/// The lowering of one rule: the names it has given, what each variable
/// holds, and the premises its patterns add.
struct Lowering {
    /// Every variable the rule names, and each one given here.
    taken: BTreeSet<String>,
    /// How often the rule names each variable.
    uses: BTreeMap<String, usize>,
    holds: BTreeMap<String, Holds>,
    /// The premises the patterns add beside the pattern over the value.
    added: Vec<Syntax>,
    words: Vec<String>,
    concludes: Vec<Conclusion>,
    way: Way,
    /// By the formula: the variable that holds the value of each form a
    /// premise reads, by the form's variable.
    values: BTreeMap<String, Syntax>,
    /// By the formula: the variable that holds what each pattern bound.
    matches: Vec<Syntax>,
    /// By the formula: the variables the patterns name.
    patterned: BTreeSet<String>,
    /// By the formula: the variables named outside every pattern and
    /// template, and those two patterns name.
    read: BTreeSet<String>,
    /// By the formula: the variables a premise that is no pattern names.
    bound: BTreeSet<String>,
    /// By the formula: the variables the templates name.
    templated: BTreeSet<String>,
}

/// `pattern` with `_` for each variable it names once that is not among
/// `kept`: the matcher binds, and writes out, only what the rule reads.
/// A variable named twice says that two parts are one, and stays. A set
/// writes no `_` among its members, so a member of a set stays as well,
/// but for the one after `...` where it stands last, which is left out:
/// `...` alone is `... _`.
fn pruned(pattern: &Syntax, kept: &BTreeSet<String>) -> Syntax {
    let mut named = Vec::new();
    pattern.variables(&mut named);
    let mut uses: BTreeMap<&str, usize> = BTreeMap::new();
    for name in &named {
        *uses.entry(name.as_str()).or_default() += 1;
    }
    let unread: BTreeSet<String> = uses
        .into_iter()
        .filter(|(name, uses)| *uses == 1 && !kept.contains(*name))
        .map(|(name, _)| name.to_string())
        .collect();
    blanked(pattern, &unread)
}

/// `node` with `_` for each variable among `unread` ([`pruned`]).
fn blanked(node: &Syntax, unread: &BTreeSet<String>) -> Syntax {
    match node {
        Syntax::Variable(name) if unread.contains(name) => Syntax::Blank,
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(blanked(operator, unread)),
            Parameters {
                items: operand
                    .items
                    .iter()
                    .map(|item| blanked(item, unread))
                    .collect(),
                terms: operand
                    .terms
                    .iter()
                    .map(|(label, term)| (label.clone(), blanked(term, unread)))
                    .collect(),
            },
        ),
        Syntax::Map(entries) if crate::select::is_set(node) => {
            let mut members: Vec<Syntax> = Vec::with_capacity(entries.len());
            for (at, (_, member)) in entries.iter().enumerate() {
                let after_dots = at > 0 && dots(&entries[at - 1].1);
                match member {
                    Syntax::Variable(name) if unread.contains(name) => {
                        if !(after_dots && at + 1 == entries.len()) {
                            members.push(member.clone());
                        }
                    }
                    Syntax::Variable(_) => members.push(member.clone()),
                    other => members.push(blanked(other, unread)),
                }
            }
            Syntax::Map(
                members
                    .into_iter()
                    .map(|member| (Syntax::Reference(String::new()), member))
                    .collect(),
            )
        }
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (blanked(key, unread), blanked(value, unread)))
                .collect(),
        ),
        Syntax::Tuple(items) => {
            Syntax::Tuple(items.iter().map(|item| blanked(item, unread)).collect())
        }
        other => other.clone(),
    }
}

/// The variables `node` names outside what it writes after a backtick.
fn unquoted(node: &Syntax, names: &mut Vec<String>) {
    match node {
        Syntax::Variable(name) => names.push(name.clone()),
        Syntax::Application(operator, operand) => {
            if node.applies() == Some(QUASIQUOTE) {
                return;
            }
            unquoted(operator, names);
            operand.items.iter().for_each(|item| unquoted(item, names));
            operand
                .terms
                .values()
                .for_each(|term| unquoted(term, names));
        }
        Syntax::Map(entries) => {
            for (key, value) in entries {
                unquoted(key, names);
                unquoted(value, names);
            }
        }
        Syntax::Tuple(items) => items.iter().for_each(|item| unquoted(item, names)),
        _ => {}
    }
}

impl Lowering {
    fn of(rule: &Core, way: Way) -> Lowering {
        let mut read: Vec<String> = Vec::new();
        let mut bound: Vec<String> = Vec::new();
        let mut patterned: BTreeMap<String, usize> = BTreeMap::new();
        for member in rule.when.iter().chain(&rule.unless) {
            match form_premise(&member.form).and_then(|(_, value)| held(value)) {
                Some(pattern) => {
                    let mut named = Vec::new();
                    pattern.variables(&mut named);
                    named.sort();
                    named.dedup();
                    for name in named {
                        *patterned.entry(name).or_default() += 1;
                    }
                }
                None => unquoted(&member.form, &mut read),
            }
        }
        for member in &rule.when {
            if form_premise(&member.form).is_none() {
                unquoted(&member.form, &mut bound);
            }
        }
        let mut templated: Vec<String> = Vec::new();
        for member in &rule.assert {
            unquoted(&member.form, &mut read);
            if let Some(template) = member
                .form
                .operand()
                .and_then(|operand| operand.items.get(1))
                .and_then(held)
            {
                template.variables(&mut templated);
            }
        }
        read.extend(
            patterned
                .iter()
                .filter(|(_, patterns)| **patterns > 1)
                .map(|(name, _)| name.clone()),
        );
        let mut named = Vec::new();
        for member in rule.when.iter().chain(&rule.unless).chain(&rule.assert) {
            member.form.variables(&mut named);
        }
        let mut uses: BTreeMap<String, usize> = BTreeMap::new();
        for name in &named {
            *uses.entry(name.clone()).or_default() += 1;
        }
        Lowering {
            taken: named.into_iter().collect(),
            uses,
            holds: BTreeMap::new(),
            added: Vec::new(),
            words: Vec::new(),
            concludes: Vec::new(),
            way,
            values: BTreeMap::new(),
            matches: Vec::new(),
            patterned: patterned.into_keys().collect(),
            read: read.into_iter().collect(),
            bound: bound.into_iter().collect(),
            templated: templated.into_iter().collect(),
        }
    }

    /// By the formula: the premise asking the matcher for `pattern` of
    /// the value `of`, giving `is`.
    fn asked(&self, of: &Syntax, pattern: &Syntax, is: Syntax) -> Syntax {
        let kept: BTreeSet<String> = self.read.union(&self.templated).cloned().collect();
        let pattern = pruned(pattern, &kept);
        phase::apply_parts(
            record(
                vec![("of", of.clone()), ("pattern", written(&pattern))],
                None,
            ),
            "syntax/match",
            is,
        )
    }

    /// By the formula: the record that reads, out of what `pattern`
    /// bound, each variable the rule names outside its patterns and
    /// templates; `None` where it names none.
    fn taken_out(&self, pattern: &Syntax) -> Option<Syntax> {
        let mut named = Vec::new();
        pattern.variables(&mut named);
        named.sort();
        named.dedup();
        let fields: Vec<(&str, Syntax)> = named
            .iter()
            .filter(|name| self.read.contains(*name))
            .map(|name| (name.as_str(), Syntax::Variable(name.clone())))
            .collect();
        (!fields.is_empty()).then(|| record(fields, Some(Syntax::Blank)))
    }

    /// By the formula: the variable that holds the value of the form
    /// `subject` names, and the premise that reads it where none did.
    fn value_of(&mut self, subject: &Syntax, premises: &mut Vec<Syntax>, folds: bool) -> Syntax {
        let key = subject.to_string();
        if let Some(value) = self.values.get(&key) {
            return value.clone();
        }
        let value = self.fresh("value");
        let read = fact(subject, VALUE, value.clone());
        premises.push(match folds {
            true => placed(&read, phase::keyword(LAYER)),
            false => read,
        });
        self.values.insert(key, value.clone());
        value
    }

    /// A variable the rule does not name, called after `what` it holds.
    fn fresh(&mut self, what: &str) -> Syntax {
        let mut at = 1;
        loop {
            let name = format!("{what}{at}");
            if self.taken.insert(name.clone()) {
                return Syntax::Variable(name);
            }
            at += 1;
        }
    }

    /// Note that the variable `name` holds `holds`. One a pattern binds
    /// twice holds the same both times.
    fn hold(&mut self, name: &str, holds: Holds, at: &Syntax) -> Result<(), Error> {
        match self.holds.insert(name.to_string(), holds) {
            Some(before) if before != holds && before != Holds::Other => Err(unsupported(format!(
                "{at}: ?{name} taking the parts not named in two places of different kinds"
            ))),
            _ => Ok(()),
        }
    }

    /// The ordinary rules `variant` of the rule called `name` is, one a
    /// conclusion.
    fn rule(
        &mut self,
        variant: &Variant,
        name: &str,
        survey: &Survey,
    ) -> Result<Vec<Syntax>, Error> {
        let rule = &variant.core;
        let mut premises = Vec::new();
        // Beside a read that names no layer, or that takes a value
        // apart and names its layer by a variable, the engine gives a
        // fold its value over nothing and says nothing of it. So every
        // read of a rule that gathers names the layer the forms are
        // held in, where everything a rule that does not gather
        // concludes about them is, and so does the fold.
        let session = phase::keyword(LAYER);
        let folds = rule
            .when
            .iter()
            .any(|member| folded(&member.form).is_some());
        // The patterns first: they say what each variable holds.
        for member in &rule.when {
            let Some((subject, value)) = form_premise(&member.form) else {
                continue;
            };
            if !matches!(subject, Syntax::Variable(_)) {
                return Err(unsupported(format!(
                    "{}: a form read that is not named by a variable",
                    member.form
                )));
            }
            let pattern = match held(value) {
                Some(pattern) => pattern,
                None => {
                    return Err(Error::Refused(format!(
                        "{} reads the form {value}, and a pattern is syntax, written after a \
                         backtick: `(?f :syntax/form `(app/greet ?who ?text))`",
                        member.form
                    )));
                }
            };
            let (Syntax::Application(_, operand), Some(word)) = (pattern, pattern.applies()) else {
                return Err(unsupported(format!(
                    "{pattern}: a pattern that does not apply a word (a rule reads the forms \
                     of its word alone)"
                )));
            };
            if !self.words.iter().any(|known| known == word) {
                self.words.push(word.to_string());
            }
            let applies = fact(
                subject,
                OPERATOR,
                Syntax::Constant(Value::String(word.to_string())),
            );
            if self.way == Way::Formula {
                premises.push(match folds {
                    true => placed(&applies, session.clone()),
                    false => applies,
                });
                let value = self.value_of(subject, &mut premises, folds);
                let matched = self.fresh("match");
                premises.push(self.asked(&value, pattern, matched.clone()));
                if let Some(taken) = self.taken_out(pattern) {
                    premises.push(phase::apply_parts(matched.clone(), "=", taken));
                }
                self.matches.push(matched);
                continue;
            }
            let operand = self.operand(operand, true)?;
            let shaped = fact(subject, VALUE, record(vec![("operand", operand)], None));
            for read in [applies, shaped] {
                premises.push(match folds {
                    true => placed(&read, session.clone()),
                    false => read,
                });
            }
            premises.append(&mut self.added);
        }
        // Then the premises that are no pattern, as written.
        for member in &rule.when {
            if form_premise(&member.form).is_some() {
                continue;
            }
            self.premise(&member.form)?;
            // The relation a premise reads, where it is a fact, and
            // whether a rule that gathers concludes it: such a relation
            // answers in a layer that depends on the rule.
            let read = phase::fact_parts(&member.form).and_then(|(_, relation, value)| {
                relation.as_label().map(|label| (label.to_string(), value))
            });
            let gathered = read
                .as_ref()
                .is_some_and(|(relation, _)| survey.concluded.get(relation).is_some_and(|by| by.0));
            let unplaced = phase::applied_layer(&member.form).is_none();
            match (folded(&member.form), &read) {
                (Some((_, into)), _) => {
                    if let Some(into) = into {
                        self.hold(into, Holds::Gathered, &member.form)?;
                    }
                    if gathered {
                        return Err(unsupported(format!(
                            "{}: gathering the values of a relation that a rule which gathers \
                             concludes",
                            member.form
                        )));
                    }
                    premises.push(match unplaced {
                        true => placed(&member.form, session.clone()),
                        false => member.form.clone(),
                    });
                }
                // What a rule that gathers concludes is read in
                // whichever layer holds it, the value whole.
                (None, Some((_, value))) if gathered && unplaced => {
                    if !matches!(
                        value,
                        Syntax::Variable(_) | Syntax::Blank | Syntax::Constant(_)
                    ) {
                        return Err(unsupported(format!(
                            "{}: taking apart the value of a relation that a rule which gathers \
                             concludes",
                            member.form
                        )));
                    }
                    let layer = self.fresh("layer");
                    premises.push(placed(&member.form, layer));
                }
                (None, Some(_)) if folds && unplaced => {
                    premises.push(placed(&member.form, session.clone()));
                }
                _ => premises.push(member.form.clone()),
            }
        }
        for name in rule.when.iter().flat_map(|member| {
            let mut named = Vec::new();
            if form_premise(&member.form).is_none() {
                member.form.variables(&mut named);
            }
            named
        }) {
            self.holds.entry(name).or_insert(Holds::Other);
        }
        // What must not hold.
        for member in &rule.unless {
            // By the formula, a pattern that must not match is the one
            // premise asking the matcher, negated; what it shares with
            // the rest of the rule is read out of what it gives.
            if self.way == Way::Formula
                && let Some((subject, value)) = form_premise(&member.form)
                && let Some(pattern) = held(value)
            {
                // The engine negates one premise, and a formula whose
                // answer is read by a pattern is two: a pattern under
                // `unless` shares no variable with the rest of the rule.
                if self.taken_out(pattern).is_some() {
                    return Err(unsupported(format!(
                        "{}: a form read under `unless` by a pattern that names a variable the \
                         rest of the rule names (the engine negates one premise, and a formula \
                         whose answer is read by a pattern is two)",
                        member.form
                    )));
                }
                let value = self.value_of(subject, &mut premises, folds);
                premises.push(phase::apply(
                    "unless",
                    vec![self.asked(&value, pattern, Syntax::Blank)],
                ));
                continue;
            }
            premises.push(phase::apply(
                "unless",
                vec![self.negated(&member.form, survey, folds)?],
            ));
        }
        // A key left out of the form: the rule takes no form that has
        // it.
        for (subject, key) in &variant.absent {
            let has = fact(subject, KEY, Syntax::Constant(Value::String(key.clone())));
            premises.push(phase::apply(
                "unless",
                vec![match folds {
                    true => placed(&has, session.clone()),
                    false => has,
                }],
            ));
        }
        let mut rules = Vec::new();
        for member in &rule.assert {
            let head = self.conclusion(&member.form, name)?;
            let mut items = vec![head];
            items.extend(premises.iter().cloned());
            // What the conclusion's template is filled by.
            items.append(&mut self.added);
            rules.push(phase::apply(Kind::Deduce.word(), items));
        }
        Ok(rules)
    }

    /// Check a premise that is no pattern: it holds no syntax, and reads
    /// nothing a rule about syntax concludes about a form.
    fn premise(&mut self, premise: &Syntax) -> Result<(), Error> {
        if quoted(premise) {
            return Err(unsupported(format!(
                "{premise}: a backtick in a premise that does not read a form by `:{FORM}`"
            )));
        }
        if let Some((_, relation, _)) = phase::fact_parts(premise)
            && let Some(label) = relation.as_label()
            && (Conclusion::of(label).is_some() || label == REWRITE)
        {
            return Err(unsupported(format!(
                "{premise}: a premise that reads what the rules about syntax conclude"
            )));
        }
        Ok(())
    }

    /// A premise that must not hold, as it is lowered.
    fn negated(&mut self, premise: &Syntax, survey: &Survey, folds: bool) -> Result<Syntax, Error> {
        if form_premise(premise).is_some() {
            return Err(unsupported(format!(
                "{premise}: a form read under `unless` (the engine negates one premise, and a \
                 pattern over a form is several)"
            )));
        }
        self.premise(premise)?;
        let reads = phase::fact_parts(premise)
            .and_then(|(_, relation, _)| relation.as_label().map(str::to_string));
        let gathered = reads
            .as_ref()
            .is_some_and(|relation| survey.concluded.get(relation).is_some_and(|by| by.0));
        // What a rule that gathers concludes answers in a layer that
        // depends on the rule, and a negation reads one layer.
        if gathered {
            return Err(unsupported(format!(
                "{premise}: `unless` of a relation that a rule which gathers concludes"
            )));
        }
        Ok(
            match folds && reads.is_some() && phase::applied_layer(premise).is_none() {
                true => placed(premise, phase::keyword(LAYER)),
                false => premise.clone(),
            },
        )
    }

    /// A conclusion as it is lowered: a template is the value it builds,
    /// and what is concluded by one of the notation's own relations
    /// carries the rule's name.
    fn conclusion(&mut self, conclusion: &Syntax, name: &str) -> Result<Syntax, Error> {
        let Some((Some(subject), relation, _)) = phase::fact_parts(conclusion) else {
            return Err(unsupported(format!(
                "{conclusion}: a conclusion that is no fact of a form"
            )));
        };
        let label = relation.as_label().unwrap_or_default();
        let written = conclusion
            .operand()
            .and_then(|operand| operand.items.get(1))
            .expect("a fact has a value");
        if phase::applied_layer(conclusion).is_some() {
            return Err(unsupported(format!(
                "{conclusion}: a conclusion that names a layer"
            )));
        }
        let value = match held(written) {
            Some(template) if self.way == Way::Formula => self.filled(template),
            Some(template) => self.template(template)?,
            None if quoted(written) => {
                return Err(unsupported(format!(
                    "{conclusion}: a backtick inside a value (a template is the whole value)"
                )));
            }
            None => written.clone(),
        };
        if label == REWRITE {
            return Err(rewrite(conclusion));
        }
        match Conclusion::of(label) {
            Some(conclusion) => {
                if !self.concludes.contains(&conclusion) {
                    self.concludes.push(conclusion);
                }
                Ok(fact(
                    subject,
                    conclusion.concluded(),
                    record(
                        vec![
                            ("rule", Syntax::Constant(Value::String(name.to_string()))),
                            ("is", value),
                        ],
                        None,
                    ),
                ))
            }
            None => Ok(fact(subject, label, value)),
        }
    }

    /// By the formula: the value the template `node` builds, a variable
    /// a premise asking `syntax/fill` binds. It is filled with what each
    /// pattern bound and, over that, what the premises that are no
    /// pattern bind of the variables it names.
    fn filled(&mut self, node: &Syntax) -> Syntax {
        if fixed(node, true) {
            return quote(node);
        }
        let mut named = Vec::new();
        node.variables(&mut named);
        named.sort();
        named.dedup();
        let others: Vec<(&str, Syntax)> = named
            .iter()
            .filter(|name| self.bound.contains(*name) && !self.patterned.contains(*name))
            .map(|name| (name.as_str(), Syntax::Variable(name.clone())))
            .collect();
        let mut with = self.matches.clone();
        if !others.is_empty() {
            with.push(record(others, None));
        }
        let with = match with.len() {
            1 => with.remove(0),
            _ => Syntax::Tuple(with),
        };
        let made = self.fresh("made");
        self.added.push(phase::apply_parts(
            record(vec![("of", written(node)), ("with", with)], None),
            "syntax/fill",
            made.clone(),
        ));
        made
    }

    /// The pattern over the value of what a call is applied to. `top` is
    /// the form a rule reads, where a struct may leave a key out.
    fn operand(&mut self, operand: &Parameters, top: bool) -> Result<Syntax, Error> {
        if let Some(fields) = struct_call(operand) {
            let mut named = Vec::new();
            let mut rest = None;
            for (key, pattern) in fields {
                let Syntax::Reference(key) = key else {
                    unreachable!("a struct of field names");
                };
                if key == REST {
                    rest = Some(match pattern {
                        Syntax::Variable(name) => {
                            self.hold(name, Holds::Terms, pattern)?;
                            pattern.clone()
                        }
                        Syntax::Blank => Syntax::Blank,
                        other => {
                            return Err(unsupported(format!(
                                "`... {other}` in a struct of a pattern: a pattern each part \
                                 not named is to match"
                            )));
                        }
                    });
                    continue;
                }
                if key == "of" {
                    return Err(unsupported(
                        "`:of` in a struct of a pattern, the part of a call with no name,",
                    ));
                }
                // A key the form may leave out is lowered as two rules,
                // which only the form a rule reads is ([`variants`]).
                if !top && all_rest(pattern).is_some() {
                    return Err(unsupported(format!(
                        "{pattern} under the key :{key} of a form inside the form a rule reads \
                         (a key such a pattern may find left out)"
                    )));
                }
                named.push((key.as_str(), self.pattern(pattern)?));
            }
            // A struct that says no `...` is read by the reader as the
            // call's named parts, so one here says it.
            return Ok(kept(
                "parameters",
                vec![
                    ("items", list(Vec::new(), None)),
                    ("terms", record(named, Some(rest.unwrap_or(Syntax::Blank)))),
                ],
            ));
        }
        let items = self.parts(
            operand.items.iter().collect(),
            &Syntax::Tuple(operand.items.clone()),
        )?;
        // The named parts are exactly the ones written: a record read
        // in a premise is open, so what it does not name is bound and
        // said to be nothing.
        let others = self.fresh("terms");
        self.added.push(phase::apply_parts(
            others.clone(),
            "=",
            Syntax::Map(Vec::new()),
        ));
        let mut named = Vec::new();
        for (label, term) in &operand.terms {
            if !top && all_rest(term).is_some() {
                return Err(unsupported(format!(
                    "{term} under the key :{label} of a form inside the form a rule reads (a \
                     key such a pattern may find left out)"
                )));
            }
            named.push((label.as_str(), self.pattern(term)?));
        }
        let terms = match named.is_empty() {
            true => others,
            false => record(named, Some(others)),
        };
        Ok(kept("parameters", vec![("items", items), ("terms", terms)]))
    }

    /// The pattern over a list of nodes `parts` say, in order.
    fn parts(&mut self, parts: Vec<&Syntax>, of: &Syntax) -> Result<Syntax, Error> {
        let Run { before, rest } = run(parts, of)?;
        let rest = match rest {
            None => None,
            Some(None | Some(Syntax::Blank)) => Some(Syntax::Blank),
            Some(Some(rest @ Syntax::Variable(name))) => {
                self.hold(name, Holds::Items, rest)?;
                Some(rest.clone())
            }
            Some(Some(other)) => {
                return Err(unsupported(format!(
                    "{of}: `... {other}`, a pattern each part not named is to match,"
                )));
            }
        };
        let mut items = Vec::new();
        for part in before {
            items.push(self.pattern(part)?);
        }
        Ok(list(items, rest))
    }

    /// The pattern over the value of the node `node` says.
    fn pattern(&mut self, node: &Syntax) -> Result<Syntax, Error> {
        if fixed(node, false) {
            return Ok(quote(node));
        }
        match node {
            Syntax::Variable(name) => {
                self.hold(name, Holds::Form, node)?;
                Ok(node.clone())
            }
            Syntax::Blank => Ok(Syntax::Blank),
            Syntax::Application(operator, operand) => {
                if node.applies() == Some(QUASIQUOTE) || node.applies() == Some(QUOTE) {
                    return Err(unsupported(format!("{node}: a quote inside a pattern")));
                }
                let operator = self.pattern(operator)?;
                let operand = self.operand(operand, false)?;
                Ok(kept(
                    "application",
                    vec![("operator", operator), ("operand", operand)],
                ))
            }
            Syntax::Map(entries) if crate::select::is_set(node) => {
                let Run { before, rest } =
                    run(entries.iter().map(|(_, member)| member).collect(), node)?;
                let entries = match (before.as_slice(), rest) {
                    // The set of one member, which is no blank: the
                    // empty set is kept as one of a blank member.
                    ([member], None) => {
                        let member = self.member(member)?;
                        list(vec![list(vec![Syntax::Blank, member], None)], None)
                    }
                    (_, None) => {
                        return Err(unsupported(format!(
                            "{node}: a set of several members with a variable among them and \
                             no `...` (a set keeps its members in an order of its own)"
                        )));
                    }
                    // Every member, as the value keeps them.
                    ([], Some(rest)) => match rest {
                        Some(rest @ Syntax::Variable(name)) => {
                            self.hold(name, Holds::Entries, rest)?;
                            rest.clone()
                        }
                        Some(Syntax::Blank) | None => Syntax::Blank,
                        Some(other) => {
                            return Err(unsupported(format!(
                                "{node}: `... {other}`, a pattern each member is to match,"
                            )));
                        }
                    },
                    // Some member, the others let be.
                    ([member], Some(rest)) => {
                        self.unread(rest, node)?;
                        let entries = self.fresh("members");
                        // The member is read before what its pattern
                        // says of it.
                        let at = self.added.len();
                        let member = self.member(member)?;
                        self.added.insert(
                            at,
                            phase::apply_parts(
                                entries.clone(),
                                "collection/member",
                                list(vec![Syntax::Blank, member], None),
                            ),
                        );
                        entries
                    }
                    (_, Some(_)) => {
                        return Err(unsupported(format!(
                            "{node}: several members of one set named in a pattern (a rule \
                             names one member, and another rule another)"
                        )));
                    }
                };
                Ok(kept("map", vec![("entries", entries)]))
            }
            Syntax::Map(entries) => {
                let rest = entries
                    .iter()
                    .find(|(key, _)| dots(key))
                    .map(|(_, rest)| rest);
                let mut keyed = Vec::new();
                for (key, value) in entries.iter().filter(|(key, _)| !dots(key)) {
                    if !fixed(key, false) {
                        return Err(unsupported(format!(
                            "{node}: a key of a map that is a variable"
                        )));
                    }
                    if all_rest(value).is_some() {
                        return Err(unsupported(format!(
                            "{value} under the key {key} of a map (a key such a pattern may \
                             find left out)"
                        )));
                    }
                    keyed.push((key, value));
                }
                let entries = match rest {
                    // Exactly these entries, in the order the value
                    // keeps them: by the bytes of their keys.
                    None => {
                        let mut ordered = Vec::new();
                        for (key, value) in keyed {
                            ordered.push((key.value()?.to_bytes(), key, value));
                        }
                        ordered.sort_by(|a, b| a.0.cmp(&b.0));
                        let mut pairs = Vec::new();
                        for (_, key, value) in ordered {
                            pairs.push(list(vec![quote(key), self.pattern(value)?], None));
                        }
                        list(pairs, None)
                    }
                    Some(rest) if keyed.is_empty() => match rest {
                        Syntax::Variable(name) => {
                            self.hold(name, Holds::Entries, rest)?;
                            rest.clone()
                        }
                        Syntax::Blank => Syntax::Blank,
                        other => {
                            return Err(unsupported(format!(
                                "{node}: `... {other}`, a pattern each entry is to match,"
                            )));
                        }
                    },
                    Some(rest) => {
                        self.unread(Some(rest), node)?;
                        let entries = self.fresh("entries");
                        for (key, value) in keyed {
                            let at = self.added.len();
                            let value = self.pattern(value)?;
                            self.added.insert(
                                at,
                                phase::apply_parts(
                                    entries.clone(),
                                    "collection/member",
                                    list(vec![quote(key), value], None),
                                ),
                            );
                        }
                        entries
                    }
                };
                Ok(kept("map", vec![("entries", entries)]))
            }
            Syntax::Tuple(items) => {
                let items = self.parts(items.iter().collect(), node)?;
                Ok(kept("tuple", vec![("items", items)]))
            }
            Syntax::Reference(_) | Syntax::Constant(_) => Ok(quote(node)),
        }
    }

    /// The pattern of a member of a set. A variable and a blank take any
    /// member but the blank the empty set is kept with.
    fn member(&mut self, member: &Syntax) -> Result<Syntax, Error> {
        let taken = match member {
            Syntax::Variable(name) => {
                self.hold(name, Holds::Form, member)?;
                member.clone()
            }
            Syntax::Blank => self.fresh("member"),
            other => return self.pattern(other),
        };
        self.added.push(phase::apply(
            "unless",
            vec![phase::apply_parts(
                taken.clone(),
                "=",
                quote(&Syntax::Blank),
            )],
        ));
        Ok(taken)
    }

    /// What takes the members of a set, or the entries of a map, beside
    /// the ones a pattern names is every one left. That is not said on
    /// the engine, so the rule may name it there and nowhere else.
    fn unread(&mut self, rest: Option<&Syntax>, of: &Syntax) -> Result<(), Error> {
        match rest {
            Some(Syntax::Variable(name)) if self.uses.get(name).copied().unwrap_or(0) > 1 => {
                Err(unsupported(format!(
                    "{of}: ?{name}, every member a pattern leaves once it has named one, read \
                     elsewhere in the rule"
                )))
            }
            Some(Syntax::Variable(_) | Syntax::Blank) | None => Ok(()),
            Some(other) => Err(unsupported(format!(
                "{of}: `... {other}`, a pattern each part not named is to match,"
            ))),
        }
    }

    /// The value the template `node` builds.
    fn template(&mut self, node: &Syntax) -> Result<Syntax, Error> {
        if fixed(node, true) {
            return Ok(quote(node));
        }
        match node {
            Syntax::Variable(name) => match self.holds.get(name) {
                Some(Holds::Form | Holds::Gathered | Holds::Other) => Ok(node.clone()),
                Some(Holds::Items | Holds::Terms | Holds::Entries) => Err(unsupported(format!(
                    "?{name}, which takes the parts a pattern does not name, written where \
                     one form stands"
                ))),
                None => Err(unsupported(format!(
                    "?{name}, a variable only a template names (one new at each use of the \
                     rule),"
                ))),
            },
            Syntax::Application(operator, operand) => {
                if node.applies() == Some(QUASIQUOTE) || node.applies() == Some(QUOTE) {
                    return Err(unsupported(format!("{node}: a quote inside a template")));
                }
                let operator = self.template(operator)?;
                let (items, terms) = match struct_call(operand) {
                    Some(fields) => {
                        let mut named = Vec::new();
                        let mut rest = None;
                        for (key, value) in fields {
                            let Syntax::Reference(key) = key else {
                                unreachable!("a struct of field names");
                            };
                            if key == REST {
                                rest = Some(self.spliced(value, &[Holds::Terms], node)?);
                                continue;
                            }
                            named.push((key.as_str(), self.template(value)?));
                        }
                        (list(Vec::new(), None), record(named, rest))
                    }
                    None => {
                        let items =
                            self.built(operand.items.iter().collect(), &[Holds::Items], node)?;
                        let mut named = Vec::new();
                        for (label, term) in &operand.terms {
                            named.push((label.as_str(), self.template(term)?));
                        }
                        (items, record(named, None))
                    }
                };
                Ok(kept(
                    "application",
                    vec![
                        ("operator", operator),
                        (
                            "operand",
                            kept("parameters", vec![("items", items), ("terms", terms)]),
                        ),
                    ],
                ))
            }
            // A set is kept as its entries, each a member. A member is
            // written here as the form it is, and what a premise
            // gathered stands as the members it gathered: reading the
            // value back takes either for the members of the set.
            Syntax::Map(entries) if crate::select::is_set(node) => {
                let parts: Vec<&Syntax> = match crate::select::is_empty_set(node) {
                    true => Vec::new(),
                    false => entries.iter().map(|(_, member)| member).collect(),
                };
                let Run { before, rest } = run(parts, node)?;
                let entries = match (before.is_empty(), rest) {
                    (true, Some(Some(rest))) => self.spliced(
                        rest,
                        &[Holds::Entries, Holds::Items, Holds::Gathered, Holds::Other],
                        node,
                    )?,
                    _ => {
                        let rest = match rest {
                            Some(Some(rest)) => {
                                Some(self.spliced(rest, &[Holds::Entries, Holds::Items], node)?)
                            }
                            Some(None) => {
                                return Err(unsupported(format!(
                                    "{node}: `...` with nothing after it in a template"
                                )));
                            }
                            None => None,
                        };
                        let mut members = Vec::new();
                        for member in before {
                            members.push(self.template(member)?);
                        }
                        list(members, rest)
                    }
                };
                // The node says that it is a set, so that one built
                // with no member reads back as the empty set.
                Ok(kept(
                    "map",
                    vec![
                        ("entries", entries),
                        ("set", Syntax::Constant(Value::Boolean(true))),
                    ],
                ))
            }
            Syntax::Map(entries) => {
                let mut pairs = Vec::new();
                let mut rest = None;
                for (key, value) in entries {
                    if dots(key) {
                        rest = Some(self.spliced(value, &[Holds::Entries], node)?);
                        continue;
                    }
                    pairs.push(list(vec![self.template(key)?, self.template(value)?], None));
                }
                Ok(kept("map", vec![("entries", list(pairs, rest))]))
            }
            Syntax::Tuple(items) => {
                let items = self.built(items.iter().collect(), &[Holds::Items], node)?;
                Ok(kept("tuple", vec![("items", items)]))
            }
            Syntax::Blank | Syntax::Reference(_) | Syntax::Constant(_) => Ok(quote(node)),
        }
    }

    /// The list of nodes a template's `parts` build, in order, what
    /// follows `...` after them.
    fn built(
        &mut self,
        parts: Vec<&Syntax>,
        holds: &[Holds],
        of: &Syntax,
    ) -> Result<Syntax, Error> {
        let Run { before, rest } = run(parts, of)?;
        let rest = match rest {
            Some(Some(rest)) => Some(self.spliced(rest, holds, of)?),
            Some(None) => {
                return Err(unsupported(format!(
                    "{of}: `...` with nothing after it in a template"
                )));
            }
            None => None,
        };
        let mut items = Vec::new();
        for part in before {
            items.push(self.template(part)?);
        }
        Ok(list(items, rest))
    }

    /// The variable after `...` in a template, where what it holds can
    /// stand there: one of `holds`.
    fn spliced(&mut self, rest: &Syntax, holds: &[Holds], of: &Syntax) -> Result<Syntax, Error> {
        let Syntax::Variable(name) = rest else {
            return Err(unsupported(format!(
                "{of}: `... {rest}`, a template written once for each part,"
            )));
        };
        match self.holds.get(name) {
            Some(held) if holds.contains(held) => Ok(rest.clone()),
            Some(held) => Err(unsupported(format!(
                "{of}: `... ?{name}` where ?{name} holds {}",
                match held {
                    Holds::Form => "one form",
                    Holds::Items => "the parts of a call or a list",
                    Holds::Terms => "the named parts of a call",
                    Holds::Entries => "the entries of a set or a map",
                    Holds::Gathered => "the set a premise gathers",
                    Holds::Other => "what a premise that is no pattern binds",
                }
            ))),
            None => Err(unsupported(format!(
                "?{name}, a variable only a template names (one new at each use of the rule),"
            ))),
        }
    }
}

/// The fact `premise` read in `layer`.
fn placed(premise: &Syntax, layer: Syntax) -> Syntax {
    let mut placed = premise.clone();
    if let Some(operand) = placed.operand_mut() {
        operand.items.push(phase::keyword("in"));
        operand.items.push(layer);
    }
    placed
}
