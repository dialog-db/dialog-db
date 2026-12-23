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
//! Nothing in it says how a form is kept, and how it is kept is not as
//! any other fact is: a form is a tree the driver holds, and each
//! pattern of the form's word reads it once, outside the engine. What
//! is kept of the form is what the rest of a rule reads, as facts:
//!
//! - that the form fits a pattern ([`Pattern::fits`]);
//! - the part each variable of the pattern took, where a premise or a
//!   conclusion of the rule's own reads it ([`Pattern::part`]), as the
//!   value its tree is kept as ([`Syntax::value`]): one fact for each
//!   member of a set the pattern names one member of;
//! - each way the form fits, an entity the parts are facts of, where a
//!   pattern that fits in several ways binds several things that have to
//!   be told together ([`Pattern::way`]).
//!
//! So a premise that reads a form is lowered to reads of those facts,
//! and no rule takes the value of a whole form apart. A pattern two
//! rules write the same and read the same is kept once ([`Pattern::id`]).
//!
//! A template of what a rule concludes about a form by one of the
//! notation's own relations ([`Conclusion`]) is not built by the engine
//! either. Nothing reads those relations but the driver, so the rule
//! concludes what fills the template, `{:rule "name" :by "template" :is
//! [values]}`, and the driver fills it as a tree ([`Head`]). A variable
//! that is a part a pattern took and that only such templates name
//! beside it is not kept at all: the driver reads it from the form
//! again. The name of the rule tells what two rules conclude from what
//! one rule concludes twice.
//!
//! A template of a relation of the author's own is the value its form
//! is kept as, built by the engine from what the premises bind, as
//! before: a variable only the templates name is the node of a variable
//! that says it is the expansion's own ([`FRESH`]).
//!
//! The pattern is still written as what it says of a form's value, a
//! record for a node and a list for its parts in order, to say what
//! each variable holds and to refuse what cannot be said; that writing
//! is not part of the rule.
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

/// The layer the facts of a form are held in while the rules are asked
/// about it: a store in memory, read as the session's own layer.
pub const LAYER: &str = "session";

/// The relation a form is said to fit a pattern by, the pattern as text:
/// what a rule that leaves a shape to another, `(unless (?f :syntax/form
/// `pattern))`, reads under its `unless`. A pattern over a form is
/// several premises and the engine negates one, so the pattern is a rule
/// of its own that concludes this, and the rule negates the one fact.
pub const FITS: &str = "syntax-rule/fits*";

/// The claims of the relations the lowered rules read and conclude: a
/// form's facts, the patterns it is said to fit, and what a rule
/// concludes about a form, each with the name of the rule that concluded
/// it.
pub const CLAIMS: &str = r#"
(claim (:syntax-rule/fits* text) :syntax.rule/fits)
(claim (:syntax-rule/expansion* any) :syntax.rule/expansion)
(claim (:syntax-rule/claim* any) :syntax.rule/claim)
(claim (:syntax-rule/induction* any) :syntax.rule/induction)
(claim (:syntax-rule/deduction* any) :syntax.rule/deduction)
(claim (:syntax-rule/error* any) :syntax.rule/error)
(claim (:syntax-rule/warning* any) :syntax.rule/warning)
"#;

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

/// The field that says a variable of a template is the expansion's own:
/// one no pattern and no premise of the rule names. Such a variable is
/// new at each use of the rule, so the value a template builds for it is
/// the node of a variable with this field beside its name, and whoever
/// reads the value back names it apart for the use it stands in.
pub const FRESH: &str = "fresh";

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
pub(super) fn dots(node: &Syntax) -> bool {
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
pub(super) fn fixed(node: &Syntax, blank: bool) -> bool {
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
pub(super) fn struct_call(operand: &Parameters) -> Option<&[(Syntax, Syntax)]> {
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

/// What a `deduce` says of relations: the ones it concludes, the ones
/// its premises read, and whether it is about syntax by what it says
/// alone.
#[derive(Clone, Debug, Default)]
pub(super) struct Said {
    /// The relations it concludes, as written.
    pub(super) concludes: Vec<String>,
    /// The relations its premises read, those under `unless` among
    /// them.
    pub(super) reads: Vec<String>,
    /// Whether it holds syntax after a backtick, or reads or concludes
    /// one of the notation's relations of syntax, `:syntax/…`.
    pub(super) syntax: bool,
}

/// What the `deduce` `form` says of relations. One the notation's own
/// rules cannot bring to its core form says of none, and is about
/// syntax where it holds a backtick.
pub(super) fn said(form: &Syntax, prelude: &phase::Rules) -> Said {
    let mut said = Said {
        syntax: quoted(form),
        ..Said::default()
    };
    let core = match Core::read(form) {
        Ok(Some(core)) => Some(core),
        Ok(None) => prelude.steps(form).ok().and_then(|steps| {
            let made = steps.last().map(|step| &step.form).unwrap_or(form);
            Core::read(made).ok().flatten()
        }),
        Err(_) => None,
    };
    let Some(core) = core else {
        return said;
    };
    let relation = |member: &phase::Member| {
        phase::fact_parts(&member.form)
            .and_then(|(_, relation, _)| relation.as_label().map(str::to_string))
    };
    said.concludes = core.assert.iter().filter_map(relation).collect();
    said.reads = core
        .when
        .iter()
        .chain(&core.unless)
        .filter_map(relation)
        .collect();
    said.syntax |= said
        .concludes
        .iter()
        .chain(&said.reads)
        .any(|relation| relation.starts_with("syntax/"));
    said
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
    /// The patterns its rules read a form by, each kept as facts of the
    /// forms that fit it.
    pub patterns: Vec<Pattern>,
    /// The templates of what it concludes about a form by the
    /// notation's own relations, each filled from what its rule
    /// concludes.
    pub heads: Vec<Head>,
}

/// A pattern a rule reads a form by, and how the forms that fit it are
/// kept: see the [module](self).
#[derive(Clone, Debug, PartialEq)]
pub struct Pattern {
    /// What names it: the relations its facts are kept under are named
    /// by it. It is of the reference of everything else here, so the
    /// same pattern read the same way by two rules is kept once.
    pub id: String,
    /// The word it applies.
    pub word: String,
    /// The pattern, as its rule writes it after the backtick.
    pub tree: Syntax,
    /// The named parts a form that fits it leaves out.
    pub absent: Vec<String>,
    /// The variables whose parts are kept as facts, in the order of
    /// their relations: the ones the rest of the rule reads.
    pub kept: Vec<String>,
    /// Whether each way a form fits is kept as an entity of its own,
    /// which the parts are facts of; otherwise they are facts of the
    /// form.
    pub each: bool,
}

impl Pattern {
    /// The relation that says a form fits, where no variable is kept
    /// and no way of fitting is told from another.
    pub fn fits(&self) -> String {
        format!("syntax-match/{}", self.id)
    }

    /// The relation each way a form fits is kept under, where each is
    /// an entity of its own.
    pub fn way(&self) -> String {
        format!("syntax-match.{}/way*", self.id)
    }

    /// The relation what the kept variable number `at` took is kept
    /// under.
    pub fn part(&self, at: usize) -> String {
        format!("syntax-match.{}/v{at}*", self.id)
    }

    /// The attribute the facts of the relation `relation` of this are
    /// kept under.
    pub fn attribute(relation: &str) -> String {
        relation
            .trim_end_matches('*')
            .replacen("syntax-match", "syntax.match", 1)
    }

    /// The claims of the relations its facts are kept under.
    pub fn claims(&self) -> Vec<String> {
        let claim = |relation: String, kind: &str| {
            format!(
                "(claim (:{relation} {kind}) :{})",
                Pattern::attribute(&relation)
            )
        };
        let mut claims = Vec::new();
        match (self.each, self.kept.is_empty()) {
            (true, _) => claims.push(claim(self.way(), "entity")),
            (false, true) => claims.push(claim(self.fits(), "boolean")),
            (false, false) => {}
        }
        for at in 0..self.kept.len() {
            claims.push(claim(self.part(at), "any"));
        }
        claims
    }
}

/// The template of a conclusion about a form by one of the notation's
/// own relations, and what fills it: see the [module](self).
#[derive(Clone, Debug, PartialEq)]
pub struct Head {
    /// What names it in what its rule concludes, under `by`.
    pub key: String,
    /// The template, as its rule writes it after the backtick.
    pub template: Syntax,
    /// The variables the rule concludes the values of, under `is`, in
    /// that order.
    pub concluded: Vec<String>,
    /// The variables that are parts a pattern took, each with its
    /// pattern: they are read from the form again and never concluded.
    pub carried: Vec<(String, String)>,
    /// The patterns of [`Head::carried`] whose way of fitting the rule
    /// concludes, under `of`, in that order.
    pub ways: Vec<String>,
}

/// A name of the reference of `said`, after `letter`: twelve digits.
fn named_by(letter: char, said: String) -> String {
    let reference = Value::String(said).reference();
    let digits: String = reference.as_bytes()[..6]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("{letter}{digits}")
}

/// Whether a pattern may fit one form in several ways: it names one
/// member of a set, or one entry of a map, and lets the others be.
fn choosy(pattern: &Syntax) -> bool {
    match pattern {
        Syntax::Application(operator, operand) => {
            choosy(operator)
                || operand.items.iter().any(choosy)
                || operand.terms.values().any(choosy)
        }
        Syntax::Map(entries) => {
            let named = match crate::select::is_set(pattern) {
                true => entries
                    .iter()
                    .position(|(_, member)| dots(member))
                    .is_some_and(|at| at > 0),
                false => entries.iter().any(|(key, _)| dots(key)) && entries.len() > 1,
            };
            named
                || entries
                    .iter()
                    .any(|(key, value)| choosy(key) || choosy(value))
        }
        Syntax::Tuple(items) => items.iter().any(choosy),
        _ => false,
    }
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
    let read = read(form, &phase::Rules::prelude())?;
    lowered(&read, &Survey::of(std::slice::from_ref(&read)))
}

/// `rule` lowered, among the rules `survey` read.
pub(super) fn lowered(rule: &Read, survey: &Survey) -> Result<Lowered, Error> {
    let mut words = Vec::new();
    let mut concludes = Vec::new();
    let mut rules = Vec::new();
    let mut patterns = Vec::new();
    let mut heads = Vec::new();
    for variant in variants(&rule.core)? {
        let mut lowering = Lowering::of(&variant.core);
        let made = lowering.rule(&variant, &rule.name, survey)?;
        patterns.append(&mut lowering.patterns);
        heads.append(&mut lowering.heads);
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
        patterns,
        heads,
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
    /// How often the templates of its conclusions name each variable.
    templated: BTreeMap<String, usize>,
    /// How often the templates of what it concludes by the notation's
    /// own relations name each variable: those are filled outside the
    /// engine.
    filled: BTreeMap<String, usize>,
    /// The forms those conclusions are about, for each variable their
    /// templates name.
    filled_about: BTreeMap<String, Vec<Syntax>>,
    /// The variables that are parts a pattern took and that only such
    /// templates name beside it, each with its pattern.
    carried: BTreeMap<String, String>,
    /// The variable that holds the way a form fits, for each pattern
    /// that keeps one.
    ways: BTreeMap<String, Syntax>,
    patterns: Vec<Pattern>,
    heads: Vec<Head>,
    holds: BTreeMap<String, Holds>,
    /// The premises the patterns add beside the pattern over the value.
    added: Vec<Syntax>,
    words: Vec<String>,
    concludes: Vec<Conclusion>,
}

impl Lowering {
    fn of(rule: &Core) -> Lowering {
        let mut named = Vec::new();
        for member in rule.when.iter().chain(&rule.unless).chain(&rule.assert) {
            member.form.variables(&mut named);
        }
        let mut uses: BTreeMap<String, usize> = BTreeMap::new();
        for name in &named {
            *uses.entry(name.clone()).or_default() += 1;
        }
        let mut templated: BTreeMap<String, usize> = BTreeMap::new();
        let mut filled: BTreeMap<String, usize> = BTreeMap::new();
        let mut filled_about: BTreeMap<String, Vec<Syntax>> = BTreeMap::new();
        for member in &rule.assert {
            let mut inside = Vec::new();
            if let Some(template) = member
                .form
                .operand()
                .and_then(|operand| operand.items.get(1))
                .and_then(held)
            {
                template.variables(&mut inside);
            }
            let about = phase::fact_parts(&member.form).and_then(|(subject, relation, _)| {
                relation
                    .as_label()
                    .is_some_and(|label| Conclusion::of(label).is_some())
                    .then(|| subject.cloned())
            });
            for name in inside {
                if let Some(about) = &about {
                    *filled.entry(name.clone()).or_default() += 1;
                    filled_about
                        .entry(name.clone())
                        .or_default()
                        .extend(about.clone());
                }
                *templated.entry(name).or_default() += 1;
            }
        }
        Lowering {
            taken: named.into_iter().collect(),
            uses,
            templated,
            filled,
            filled_about,
            carried: BTreeMap::new(),
            ways: BTreeMap::new(),
            patterns: Vec::new(),
            heads: Vec::new(),
            holds: BTreeMap::new(),
            added: Vec::new(),
            words: Vec::new(),
            concludes: Vec::new(),
        }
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
            // The pattern is checked as what it says of a form's
            // value, which says what each variable holds and refuses
            // what cannot be said. The form is read by it outside the
            // engine, and the rule reads what is kept of that.
            self.operand(operand, true)?;
            self.added.clear();
            let mut inside = Vec::new();
            pattern.variables(&mut inside);
            let mut kept: Vec<String> = Vec::new();
            let mut carried: Vec<String> = Vec::new();
            for name in &inside {
                if kept.contains(name) || carried.contains(name) {
                    continue;
                }
                let here = inside.iter().filter(|other| *other == name).count();
                let filled = self.filled.get(name).copied().unwrap_or(0);
                // A part is read again from the form a conclusion is
                // about, so one a conclusion about another form names
                // is kept.
                let elsewhere = self
                    .filled_about
                    .get(name)
                    .is_some_and(|about| about.iter().any(|about| about != subject));
                if elsewhere || self.uses.get(name).copied().unwrap_or(0) > here + filled {
                    kept.push(name.clone());
                } else if filled > 0 {
                    carried.push(name.clone());
                }
            }
            let absent: Vec<String> = variant
                .absent
                .iter()
                .filter(|(of, _)| of == subject)
                .map(|(_, key)| key.clone())
                .collect();
            let each = choosy(pattern) && kept.len() + usize::from(!carried.is_empty()) > 1;
            let said = Pattern {
                id: named_by('p', format!("{pattern}\n{absent:?}\n{kept:?}\n{each}")),
                word: word.to_string(),
                tree: pattern.clone(),
                absent,
                kept,
                each,
            };
            let mut reads = Vec::new();
            let holder = match said.each {
                true => {
                    let way = self.fresh("way");
                    reads.push(fact(subject, &said.way(), way.clone()));
                    self.ways.insert(said.id.clone(), way.clone());
                    way
                }
                false => subject.clone(),
            };
            if !said.each && said.kept.is_empty() {
                reads.push(fact(
                    subject,
                    &said.fits(),
                    Syntax::Constant(Value::Boolean(true)),
                ));
            }
            for (at, name) in said.kept.iter().enumerate() {
                reads.push(fact(
                    &holder,
                    &said.part(at),
                    Syntax::Variable(name.clone()),
                ));
            }
            for read in reads {
                premises.push(match folds {
                    true => placed(&read, session.clone()),
                    false => read,
                });
            }
            for name in carried {
                self.carried.insert(name, said.id.clone());
            }
            self.patterns.push(said);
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
        // What must not hold. A form read under `unless` is a shape
        // the rule leaves to another: a rule of its own says which forms
        // fit the pattern, and this rule takes none of them.
        let mut fitting = Vec::new();
        for member in &rule.unless {
            let negated = match form_premise(&member.form) {
                Some((subject, value)) => {
                    let fits = self.fits(&member.form, subject, value)?;
                    let helper = Core {
                        when: vec![phase::Member::at(member.form.clone(), Vec::new())],
                        assert: vec![phase::Member::at(fits.clone(), Vec::new())],
                        ..Core::new(Kind::Deduce)
                    };
                    for variant in variants(&helper)? {
                        let mut shape = Lowering::of(&variant.core);
                        fitting.extend(shape.rule(&variant, name, survey)?);
                        self.patterns.append(&mut shape.patterns);
                    }
                    match folds {
                        true => placed(&fits, session.clone()),
                        false => fits,
                    }
                }
                None => self.negated(&member.form, survey, folds)?,
            };
            premises.push(phase::apply("unless", vec![negated]));
        }
        let mut rules = Vec::new();
        for member in &rule.assert {
            let head = self.conclusion(&member.form, name)?;
            let mut items = vec![head];
            items.extend(premises.iter().cloned());
            rules.push(phase::apply(Kind::Deduce.word(), items));
        }
        rules.extend(fitting);
        Ok(rules)
    }

    /// The fact that the form `subject` fits the pattern `value` holds,
    /// which `premise` reads under `unless`: `(?f :syntax-rule/fits*
    /// "pattern")`. The pattern says a shape of the form alone, so a
    /// variable of it is its own: one the rule names elsewhere would
    /// join the shape to the rest of the rule, which one fact about the
    /// form does not say.
    fn fits(&self, premise: &Syntax, subject: &Syntax, value: &Syntax) -> Result<Syntax, Error> {
        if !matches!(subject, Syntax::Variable(_)) {
            return Err(unsupported(format!(
                "{premise}: a form read that is not named by a variable"
            )));
        }
        let Some(pattern) = held(value) else {
            return Err(Error::Refused(format!(
                "{premise} reads the form {value}, and a pattern is syntax, written after a \
                 backtick: `(unless (?f :syntax/form `(app/greet :world)))`"
            )));
        };
        let mut inside = Vec::new();
        pattern.variables(&mut inside);
        for name in &inside {
            let here = inside.iter().filter(|other| *other == name).count();
            if self.uses.get(name).copied().unwrap_or(0) > here {
                return Err(unsupported(format!(
                    "{premise}: ?{name}, a variable of a pattern under `unless` that the rule \
                     names elsewhere (the pattern says a shape of the form alone)"
                )));
            }
        }
        Ok(fact(
            subject,
            FITS,
            Syntax::Constant(Value::String(pattern.to_string())),
        ))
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
        let template = held(written);
        let value = match template {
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
                let rule = Syntax::Constant(Value::String(name.to_string()));
                let Some(template) = template else {
                    return Ok(fact(
                        subject,
                        conclusion.concluded(),
                        record(vec![("rule", rule), ("is", value)], None),
                    ));
                };
                // A template is filled outside the engine: the rule
                // concludes what fills it.
                let mut inside = Vec::new();
                template.variables(&mut inside);
                let mut head = Head {
                    key: String::new(),
                    template: template.clone(),
                    concluded: Vec::new(),
                    carried: Vec::new(),
                    ways: Vec::new(),
                };
                for name in inside {
                    if let Some(pattern) = self.carried.get(&name) {
                        if !head.carried.iter().any(|(held, _)| *held == name) {
                            head.carried.push((name, pattern.clone()));
                        }
                        if self.ways.contains_key(pattern) && !head.ways.contains(pattern) {
                            head.ways.push(pattern.clone());
                        }
                    } else if self.holds.contains_key(&name) && !head.concluded.contains(&name) {
                        head.concluded.push(name);
                    }
                }
                head.key = named_by(
                    'h',
                    format!(
                        "{name}\n{template}\n{:?}\n{:?}\n{:?}",
                        head.concluded, head.carried, head.ways
                    ),
                );
                let mut fields = vec![
                    ("rule", rule),
                    ("by", Syntax::Constant(Value::String(head.key.clone()))),
                    (
                        "is",
                        Syntax::Tuple(
                            head.concluded
                                .iter()
                                .map(|name| Syntax::Variable(name.clone()))
                                .collect(),
                        ),
                    ),
                ];
                if !head.ways.is_empty() {
                    fields.push((
                        "of",
                        Syntax::Tuple(
                            head.ways
                                .iter()
                                .map(|pattern| self.ways[pattern].clone())
                                .collect(),
                        ),
                    ));
                }
                self.heads.push(head);
                Ok(fact(subject, conclusion.concluded(), record(fields, None)))
            }
            None => Ok(fact(subject, label, value)),
        }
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
                // A variable only the templates name is the expansion's
                // own, new at each use of the rule: the node says so,
                // and whoever puts the expansion in its place names it
                // apart ([`FRESH`]). One named once joins nothing.
                None if self.templated.get(name).copied().unwrap_or(0) < 2 => {
                    Err(Error::Refused(format!(
                        "the expansion of a rule about syntax names ?{name} once, and no part \
                         of its pattern is ?{name}. A variable that only the expansion names \
                         is new at each use of the rule, and one named once joins nothing: it \
                         is a variable of the pattern misspelt, or a part that `_` says"
                    )))
                }
                None => Ok(kept(
                    "variable",
                    vec![
                        ("name", Syntax::Constant(Value::String(name.clone()))),
                        (FRESH, Syntax::Constant(Value::Boolean(true))),
                    ],
                )),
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
                "{of}: `... ?{name}` where ?{name} is a variable only a template names, which \
                 holds no parts,"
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
