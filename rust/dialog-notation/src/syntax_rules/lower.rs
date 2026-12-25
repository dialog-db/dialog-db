//! Lowering: a rule about syntax, as its author writes it, made the
//! ordinary `deduce` rules the engine evaluates.
//!
//! An author reads a form by a pattern after a backtick and concludes
//! forms by templates after one:
//!
//! ```clj
//! (deduce (?f :app.do/assert* ?fact)
//!   (?f :syntax/form `(app/do {:effect #{... ?effects} ... ?keys}))
//!   (?effects collection/member ?effect)
//!   (?effect = `(assert ?fact)))
//! ```
//!
//! Nothing in it says how a form is kept, and how it is kept is not as
//! any other fact is: a form is a tree the driver holds, and each
//! pattern of the form's word is matched against it once, outside the
//! engine, by the notation's matcher
//! ([`every`](crate::pattern::every::every)). The pattern is not
//! rewritten for the engine: it is kept as its author wrote it
//! ([`Pattern::tree`]), so what a pattern can say is what the matcher
//! reads, and nothing is refused here for being hard to say. What is
//! kept of the form is what the rest of a rule reads, as facts:
//!
//! - that the form fits a pattern ([`Pattern::fits`]);
//! - what each variable of the pattern took, where a premise or a
//!   conclusion of the rule's own reads it ([`Pattern::part`]): one
//!   form as the value its tree is kept as ([`Syntax::value`]), the
//!   parts not named as a list of them, the named parts not named as a
//!   record ([`Takes`]);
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
//! concludes what fills the template, `{:by "template" :is [values] :of
//! [ways]}`, and the driver fills it by the notation's fill
//! ([`fill_in`](crate::pattern::fill_in)) ([`Head`]). A variable that
//! is a part a pattern took and that only such templates name beside it
//! is not kept at all: the driver takes it from the way the form was
//! matched. Nothing a rule concludes says which rule it is: its name is
//! no part of it, and the driver is told which rule concluded by a copy
//! of the rule it compiles in its place ([`origin`]).
//!
//! A run the rule reads only member by member,
//! `(?facts collection/member ?fact)`, is kept as a fact a member and
//! not as a list, and that premise is a read of those facts
//! ([`Pattern::members`]): the matcher has the members in hand, and the
//! engine takes no list apart.
//!
//! A template of a relation of the author's own is the value its form
//! is kept as, built by the engine from what the premises bind: a
//! variable only the templates name is the node of a variable that says
//! it is the expansion's own ([`FRESH`]). The engine builds a value from
//! parts in order, so such a template is held to what that can say, and
//! what it cannot is refused as not yet supported on the engine.
//!
//! The pattern and each template are walked once here, to say what each
//! variable holds and to refuse, by name, a rule that could take no
//! form or fill no template: a variable that is one form in one place
//! and several in another, `...` inside a pattern or a template that is
//! itself repeated, a repeat of nothing, a variable only a template
//! names once. Nothing is lowered to a rule that means something else.

use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::Value;

use crate::Error;
use crate::pattern::{REST, rest, rest_of};
use crate::phase::{self, Core, Kind};
use crate::primitive::{QUASIQUOTE, QUOTE};
use crate::syntax::{Parameters, Syntax};

pub mod whole;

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
/// concludes about a form.
pub const CLAIMS: &str = r#"
(claim (:syntax-rule/fits* text) :syntax.rule/fits)
(claim (:syntax-rule/expansion* any) :syntax.rule/expansion)
(claim (:syntax-rule/claim* any) :syntax.rule/claim)
(claim (:syntax-rule/induction* any) :syntax.rule/induction)
(claim (:syntax-rule/deduction* any) :syntax.rule/deduction)
(claim (:syntax-rule/error* any) :syntax.rule/error)
(claim (:syntax-rule/warning* any) :syntax.rule/warning)
(claim (:syntax-rule/origin* any) :syntax.rule/origin)
"#;

/// The relation the copy of a lowered rule compiled in its place concludes
/// ([`origin`]): about a form, what the rule concluded, by which
/// relation, and which rule it is.
pub const ORIGIN: &str = "syntax-rule/origin*";

/// The field of what [`ORIGIN`] holds that says what was concluded.
pub const ORIGIN_CONCLUDED: &str = "concluded";
/// The field that says by which relation: [`Conclusion::kind`].
pub const ORIGIN_KIND: &str = "kind";
/// The field that says which rule: what the copy was made with.
pub const ORIGIN_RULE: &str = "rule";

/// The copy of the lowered rule `rule` that says which rule concluded:
/// the same premises, and in place of `(?f :syntax-rule/expansion*
/// value)` the conclusion `(?f :syntax-rule/origin* {concluded: value,
/// kind: "expansion", rule: marker})`; where `value` is the record the
/// inversion's lowering writes, `{by: … is: … of: …}`, `kind` and `rule`
/// are fields of it and there is no `concluded`. `None` for a rule that concludes
/// no relation of the notation's own about a form.
///
/// A rule cannot say which rule it is, its entity being of its own
/// form, so the driver compiles this copy in its place and asks the
/// copy: one query answers every relation the rules conclude, each row
/// with its rule. The copy is no part of what tells a rule from another.
pub(super) fn origin(rule: &Syntax, marker: &str, eval: super::Eval) -> Option<Syntax> {
    let operand = rule
        .operand()
        .filter(|_| rule.applies() == Some(Kind::Deduce.word()))?;
    let (head, premises) = operand.items.split_first()?;
    let (subject, relation, value) = phase::fact_parts(head)?;
    let label = relation.as_label()?;
    let conclusion = Conclusion::ALL
        .into_iter()
        .find(|conclusion| conclusion.concluded() == label)?;
    let kind = Syntax::Constant(Value::String(conclusion.kind().into()));
    let marker = Syntax::Constant(Value::String(marker.into()));
    // Where the rule concludes a record of its own, what fills a
    // template, the two fields are written into it: one record is built
    // for a row and not two.
    let said = match value {
        Syntax::Map(mut entries)
            if eval == super::Eval::Inverted
                && entries.iter().all(|(key, _)| {
                    matches!(key, Syntax::Reference(name) if ["by", "is", "of"].contains(&name.as_str()))
                }) =>
        {
            entries.push((phase::member_key(ORIGIN_KIND), kind));
            entries.push((phase::member_key(ORIGIN_RULE), marker));
            Syntax::Map(entries)
        }
        value => record(
            vec![
                (ORIGIN_CONCLUDED, value),
                (ORIGIN_KIND, kind),
                (ORIGIN_RULE, marker),
            ],
            None,
        ),
    };
    let mut items = vec![fact(subject?, ORIGIN, said)];
    items.extend(premises.iter().cloned());
    Some(Syntax::Application(
        Box::new(Syntax::Reference(Kind::Deduce.word().to_string())),
        Parameters {
            items,
            terms: operand.terms.clone(),
        },
    ))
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

    /// The relation a lowered rule concludes it by.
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

    /// What the origin of a conclusion calls its kind: the name of the
    /// relation with no namespace and no star.
    pub fn kind(self) -> &'static str {
        match self {
            Conclusion::Expansion => "expansion",
            Conclusion::Claim => "claim",
            Conclusion::Induction => "induction",
            Conclusion::Deduction => "deduction",
            Conclusion::Error => "error",
            Conclusion::Warning => "warning",
        }
    }

    /// The conclusion of the kind `kind` ([`Conclusion::kind`]).
    pub fn of_kind(kind: &str) -> Option<Conclusion> {
        Conclusion::ALL
            .into_iter()
            .find(|conclusion| conclusion.kind() == kind)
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

/// The formula that reads each member of a collection.
const MEMBER: &str = "collection/member";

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

/// Whether `node` is `...`, the key of a map that stands before what
/// takes the entries not named. Among the parts of a call or a list
/// and the members of a set, `...` and the form after it are one node
/// ([`rest_of`]).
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
        items.push(self::rest(rest));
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
/// template read them: the parts before `... form`, the form,
/// `Some(None)` where it is `_`, as of `...` with nothing after it, and
/// the parts written after that, the last ones.
struct Run<'a> {
    before: Vec<&'a Syntax>,
    rest: Option<Option<&'a Syntax>>,
    after: Vec<&'a Syntax>,
}

impl Run<'_> {
    /// This run where nothing may be written after `... rest`.
    fn closed(self, of: &Syntax) -> Result<Self, Error> {
        match self.after.is_empty() {
            true => Ok(self),
            false => Err(unsupported(format!(
                "{of}: a part written after `... rest`"
            ))),
        }
    }
}

/// `parts` as a run.
fn run<'a>(parts: Vec<&'a Syntax>) -> Run<'a> {
    match parts.iter().position(|part| rest_of(part).is_some()) {
        None => Run {
            before: parts,
            rest: None,
            after: Vec::new(),
        },
        Some(at) => Run {
            rest: Some(rest_of(parts[at]).filter(|rest| **rest != Syntax::Blank)),
            after: parts[at + 1..].to_vec(),
            before: parts[..at].to_vec(),
        },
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

/// What a variable of a pattern takes of a form that fits, as the
/// notation's matcher binds it ([`crate::pattern::Binding`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Takes {
    /// One form.
    One,
    /// Several forms in order: the parts of a list or the members of a
    /// set after `...`, or what a variable of a pattern written after
    /// `...` took of each part.
    Many,
    /// The members of a set a variable alone took, `#{... ?rest}`: one
    /// set.
    Set,
    /// The named parts of a call, or the entries of a map, that a
    /// struct does not name, each under its label.
    Row,
    /// The parts of a call after the ones named, and its named parts
    /// beside them.
    ManyRow,
}

/// How the value a rule concludes for a variable of a template is read
/// where the template is filled.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reads {
    /// A part a pattern took, kept as a fact ([`Pattern::kept`]).
    Part(Takes),
    /// The set a premise gathers, `(distinct ?x)`: its members.
    Gathered,
    /// What a premise that is no pattern binds: a list or a set of the
    /// engine is its items, and anything else the one form its value
    /// keeps.
    Other,
}

/// What a variable holds, by where a pattern or a premise binds it.
type Holds = Reads;

/// What an author's rule says, before any of it is lowered.
#[derive(Clone, Debug)]
pub(super) struct Read {
    /// The core form the rule is.
    core: Core,
    /// What its author calls the rule, where they call it anything. A
    /// name is said about a rule and is no part of it: it is in nothing
    /// the rule is lowered to.
    pub(super) name: Option<String>,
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
    // A set pattern whose parts do not say which of them holds a
    // member is refused here, where the rule is written.
    for member in core.when.iter().chain(&core.unless) {
        if let Some(pattern) = form_premise(&member.form).and_then(|(_, value)| held(value)) {
            crate::pattern::parts::check(pattern)
                .map_err(|error| Error::SetPattern(pattern.to_string(), error))?;
        }
    }
    // What a part written `... PATTERN` collects is written back under
    // `...` in what the rule concludes, and read nowhere else.
    crate::pattern::collected::check(
        crate::pattern::collected::Over::Syntax,
        core.when.iter().map(|member| &member.form),
        core.unless.iter().map(|member| &member.form),
        core.assert.iter().map(|member| &member.form),
    )
    .map_err(Error::Collected)?;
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
    let name = core.key("name").map(|name| match (name.as_label(), name) {
        (Some(label), _) => label.to_string(),
        (None, Syntax::Constant(Value::String(text))) => text.clone(),
        (None, other) => other.to_string(),
    });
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
    /// What its author calls the rule, where they call it anything. No
    /// rule it is lowered to says it.
    pub name: Option<String>,
    /// The relations it concludes, as its author writes them, in the
    /// order written.
    pub relations: Vec<String>,
    /// The words its patterns apply: a form of another word is none of
    /// the rule's.
    pub words: Vec<String>,
    /// What it concludes about a form by the notation's own relations.
    pub concludes: Vec<Conclusion>,
    /// The ordinary rules it is, each a `deduce` the notation checks and
    /// compiles as any rule.
    pub rules: Vec<Syntax>,
    /// For each of [`Lowered::rules`], the words of the patterns it
    /// reads a form by outside `unless`: it concludes nothing where the
    /// forms asked about apply none of one of them, since a form fits a
    /// pattern of its own word alone.
    pub needs: Vec<Vec<String>>,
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
    /// same pattern read the same way by two rules, the same variables
    /// of it read by the rest of each, is kept once.
    pub id: String,
    /// The word it applies.
    pub word: String,
    /// The pattern, as its rule writes it after the backtick.
    pub tree: Syntax,
    /// The pattern a form is matched by: [`Pattern::tree`] with `_` for
    /// each variable nothing reads, where the matcher takes a form by
    /// one exactly as by the other, so that a part nobody reads is not
    /// copied out of the form.
    pub read: Syntax,
    /// The variables whose parts are kept as facts, in the order of
    /// their relations: the ones the rest of the rule reads.
    pub kept: Vec<String>,
    /// What each of [`Pattern::kept`] takes, which says how its part is
    /// kept as a value.
    pub takes: Vec<Takes>,
    /// Whether each way a form fits is kept as an entity of its own,
    /// which the parts are facts of; otherwise they are facts of the
    /// form.
    pub each: bool,
    /// Those of [`Pattern::kept`] the rule reads only member by member:
    /// a run, named once in the pattern and elsewhere only as what a
    /// premise outside `unless` reads a member of,
    /// `(?facts collection/member ?fact)`. The matcher holds its
    /// members already, so each is kept as a fact of its own under the
    /// variable's relation, the list is not kept, and the premise is
    /// lowered to a read of that relation: the engine is asked for no
    /// member of a list.
    ///
    /// Where such a run took no member the rule concludes nothing of
    /// the form, since the premise finds none: nothing at all is kept
    /// of that way. A pattern another rule reads another way is another
    /// pattern.
    pub members: Vec<String>,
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
    /// The template, as its rule writes it after the backtick, but
    /// that a set a premise gathers, written where one form stands, is
    /// written as the set of its members, `#{... ?gathered}`.
    pub template: Syntax,
    /// The variables the rule concludes the values of, under `is`, in
    /// that order.
    pub concluded: Vec<String>,
    /// How the value concluded for each of [`Head::concluded`] is read.
    pub reads: Vec<Reads>,
    /// The variables the template writes as the entries a struct does
    /// not name, `{... ?rest}`.
    pub rows: Vec<String>,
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
    #[cfg(feature = "repository")]
    if super::record::on() {
        super::record::note(&form.to_string(), &[]);
    }
    let read = read(form, &phase::Rules::prelude())?;
    lowered(&read, &Survey::of(std::slice::from_ref(&read)))
}

/// [`lower`], for the way `eval` evaluates rules.
pub fn lower_by(form: &Syntax, eval: super::Eval) -> Result<Lowered, Error> {
    let read = read(form, &phase::Rules::prelude())?;
    let survey = Survey::of(std::slice::from_ref(&read));
    match eval {
        super::Eval::Inverted => lowered(&read, &survey),
        super::Eval::Engine => whole::lowered(&read, &survey),
    }
}

/// `rule` lowered, among the rules `survey` read.
pub(super) fn lowered(rule: &Read, survey: &Survey) -> Result<Lowered, Error> {
    let mut words = Vec::new();
    let mut concludes = Vec::new();
    let mut rules = Vec::new();
    let mut needs = Vec::new();
    let mut patterns = Vec::new();
    let mut heads = Vec::new();
    {
        let core = matched_members(&rule.core);
        let mut lowering = Lowering::of(&core);
        let made = lowering.rule(&core, survey)?;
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
        for (made, needed) in made {
            rules.push(made);
            needs.push(needed);
        }
    }
    Ok(Lowered {
        name: rule.name.clone(),
        relations: rule.concludes.clone(),
        words,
        concludes,
        rules,
        needs,
        patterns,
        heads,
    })
}

/// The variable and the pattern of a premise that takes a value apart
/// by a pattern written after a backtick: `` (?member = `(assert ?fact)) ``.
pub(super) fn taken_apart(premise: &Syntax) -> Option<(&str, &Syntax)> {
    match phase::formula_parts(premise)? {
        (Syntax::Variable(name), "=", written) => Some((name.as_str(), held(written)?)),
        _ => None,
    }
}

/// `rule` with each member it reads one at a time by a pattern read by
/// the matcher instead of the engine.
///
/// A rule asks for a row a member by taking the members as one value,
/// reading each, and taking it apart:
///
/// ```text
/// (?f :syntax/form `(app/do {:effect #{... ?effects}}))
/// (?effects collection/member ?effect)
/// (?effect = `(assert ?fact))
/// ```
///
/// Where nothing else names `?effects` or `?effect`, the set says no
/// other part that takes several, and the pattern names one variable
/// once, the three say what a run of the pattern kept member by member
/// says ([`Pattern::members`]): the members that fit are told by the
/// matcher where the form is read, each is kept as a fact, and the
/// engine reads the fact. The rule concludes the same, and nothing is
/// asked of the engine about a member that does not fit.
fn matched_members(rule: &Core) -> Core {
    let mut core = rule.clone();
    let uses = |core: &Core, name: &str| {
        let mut named = Vec::new();
        for member in core.when.iter().chain(&core.unless).chain(&core.assert) {
            member.form.variables(&mut named);
        }
        named.iter().filter(|other| *other == name).count()
    };
    let mut at = 0;
    while at < core.when.len() {
        let folded = (|| {
            let (member, shape) = taken_apart(&core.when[at].form)?;
            let mut named = Vec::new();
            shape.variables(&mut named);
            let [taken] = named.as_slice() else {
                return None;
            };
            // A pattern that takes several of a member, or lets it leave
            // a key out, is no part under `...`: the engine reads it.
            if matches!(shape, Syntax::Variable(_))
                || uses(&core, member) != 2
                || takes_several_or_none(shape)
            {
                return None;
            }
            let (read, set) =
                core.when.iter().enumerate().find_map(
                    |(read, premise)| match phase::formula_parts(&premise.form)? {
                        (Syntax::Variable(set), MEMBER, Syntax::Variable(out)) if out == member => {
                            Some((read, set.clone()))
                        }
                        _ => None,
                    },
                )?;
            if uses(&core, &set) != 2 || set == *taken {
                return None;
            }
            // The run takes what fits the pattern, under the name that
            // took every member, and the others are let be.
            let run = rest(crate::pattern::replaced(
                shape,
                &BTreeMap::from([(taken.clone(), Syntax::Variable(set.clone()))]),
            ));
            let reads = phase::apply_parts(
                Syntax::Variable(set.clone()),
                MEMBER,
                Syntax::Variable(taken.clone()),
            );
            Some((read, set, run, reads))
        })();
        let Some((read, set, run, reads)) = folded else {
            at += 1;
            continue;
        };
        let placed = core.when.iter_mut().any(|premise| {
            form_premise(&premise.form).is_some() && member_run(&mut premise.form, &set, &run)
        });
        if !placed {
            at += 1;
            continue;
        }
        core.when[read].form = reads;
        core.when.remove(at);
    }
    core
}

/// Whether `pattern` holds `...` or a key that may be left out,
/// `(option …)`, at any depth.
fn takes_several_or_none(pattern: &Syntax) -> bool {
    let key = |held: &Syntax| phase::under_key(held).0 || takes_several_or_none(held);
    if rest_of(pattern).is_some() {
        return true;
    }
    match pattern {
        Syntax::Tuple(items) => items.iter().any(takes_several_or_none),
        Syntax::Map(entries) => entries.iter().any(|(name, held)| {
            matches!(name, Syntax::Reference(name) if name == REST) || key(held)
        }),
        Syntax::Application(operator, operand) => {
            takes_several_or_none(operator)
                || operand.items.iter().any(takes_several_or_none)
                || operand.terms.values().any(key)
        }
        _ => false,
    }
}

/// Put `run` and `...` in the place of `... ?set` in the set of `node`
/// that says it beside members written out alone. `false`, and nothing
/// changed, where no set of `node` says so.
fn member_run(node: &mut Syntax, set: &str, run: &Syntax) -> bool {
    let takes =
        |member: &Syntax| matches!(rest_of(member), Some(Syntax::Variable(name)) if name == set);
    match node {
        Syntax::Map(entries) if crate::select::is_set(&Syntax::Map(entries.clone())) => {
            let Some(at) = entries.iter().position(|(_, member)| takes(member)) else {
                return entries
                    .iter_mut()
                    .any(|(_, member)| member_run(member, set, run));
            };
            let alone = entries.iter().enumerate().all(|(other, (_, member))| {
                other == at || (rest_of(member).is_none() && fixed(member, false))
            });
            if !alone {
                return false;
            }
            entries[at].1 = run.clone();
            entries.push((Syntax::Reference(String::new()), rest(Syntax::Blank)));
            true
        }
        Syntax::Map(entries) => entries
            .iter_mut()
            .any(|(_, value)| member_run(value, set, run)),
        Syntax::Tuple(items) => items.iter_mut().any(|item| member_run(item, set, run)),
        Syntax::Application(operator, operand) => {
            member_run(operator, set, run)
                || operand
                    .items
                    .iter_mut()
                    .chain(operand.terms.values_mut())
                    .any(|item| member_run(item, set, run))
        }
        _ => false,
    }
}

/// Whether `premise` reads a member of what the variable `name` holds:
/// `(?name collection/member anything)`.
fn reads_member_of(premise: &Syntax, name: &str) -> bool {
    let Syntax::Application(input, operand) = premise else {
        return false;
    };
    matches!(&**input, Syntax::Variable(held) if held == name)
        && operand.terms.is_empty()
        && matches!(
            operand.items.as_slice(),
            [Syntax::Reference(word), _] if word == MEMBER
        )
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
    /// The runs kept member by member ([`Pattern::members`]): for each
    /// variable, what its members are facts of and the relation they
    /// are kept under.
    members: BTreeMap<String, (Syntax, String)>,
    patterns: Vec<Pattern>,
    heads: Vec<Head>,
    holds: BTreeMap<String, Holds>,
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
            members: BTreeMap::new(),
            patterns: Vec::new(),
            heads: Vec::new(),
            holds: BTreeMap::new(),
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

    /// Note that the variable `name` of a pattern takes `takes` at
    /// `at`. A rest names the parts of a call under its name and the
    /// named parts beside them, so a variable may take both; one that
    /// takes one form in one place and several in another fits no form,
    /// since the matcher binds a name to one thing.
    fn take(&mut self, name: &str, takes: Takes, at: &Syntax) -> Result<(), Error> {
        let both = match (self.holds.get(name), takes) {
            (None | Some(Reads::Gathered | Reads::Other), takes) => takes,
            (Some(Reads::Part(before)), takes) if *before == takes => takes,
            (Some(Reads::Part(Takes::Set)), _) | (Some(Reads::Part(_)), Takes::Set) => {
                return Err(Error::Refused(format!(
                    "{at}: ?{name} takes the members of a set in one place of a pattern and \
                     another thing in another, and a variable is one thing wherever it stands: \
                     give the two different names"
                )));
            }
            (Some(Reads::Part(Takes::One)), _) | (Some(Reads::Part(_)), Takes::One) => {
                return Err(Error::Refused(format!(
                    "{at}: ?{name} takes one form in one place of a pattern and the parts not \
                     named in another, and a variable is one thing wherever it stands: no form \
                     fits the pattern"
                )));
            }
            (Some(Reads::Part(_)), _) => Takes::ManyRow,
        };
        self.holds.insert(name.to_string(), Reads::Part(both));
        Ok(())
    }

    /// Where `premise` reads a member of a run kept member by member
    /// ([`Pattern::members`]): what the members are facts of, the
    /// relation they are kept under, and what the premise reads the
    /// member as.
    fn member_kept(&self, premise: &Syntax) -> Option<(Syntax, String, Syntax)> {
        let Syntax::Application(input, operand) = premise else {
            return None;
        };
        let Syntax::Variable(name) = &**input else {
            return None;
        };
        let (holder, relation) = self.members.get(name)?;
        if !reads_member_of(premise, name) {
            return None;
        }
        Some((
            holder.clone(),
            relation.clone(),
            operand.items.get(1)?.clone(),
        ))
    }

    /// The ordinary rules the rule `rule` is, one a conclusion, each
    /// with the words of the patterns it reads a form by outside
    /// `unless` ([`Lowered::needs`]).
    fn rule(&mut self, rule: &Core, survey: &Survey) -> Result<Vec<(Syntax, Vec<String>)>, Error> {
        let mut premises = Vec::new();
        let mut needed: Vec<String> = Vec::new();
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
        // Those that hold nothing where the form leaves their key out.
        let nothing =
            crate::pattern::collected::may_be_nothing(rule.when.iter().map(|member| &member.form));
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
            let (Syntax::Application(..), Some(word)) = (pattern, pattern.applies()) else {
                return Err(unsupported(format!(
                    "{pattern}: a pattern that does not apply a word (a rule reads the forms \
                     of its word alone)"
                )));
            };
            if !self.words.iter().any(|known| known == word) {
                self.words.push(word.to_string());
            }
            if !needed.iter().any(|known| known == word) {
                needed.push(word.to_string());
            }
            // The form is read by the pattern outside the engine, by
            // the notation's matcher, and the rule reads what is kept
            // of that. The pattern is walked here for what each of its
            // variables takes, and for what the matcher fits no form by.
            self.surveyed(pattern, false)?;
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
            // A form fits a pattern in one way or in none, so no way is
            // told from another. The way is kept where a part of it may
            // be nothing: no fact says such a part, and the way still
            // says that the form fits.
            let each = kept.iter().any(|name| nothing.contains(name));
            let takes = kept
                .iter()
                .map(|name| match self.holds.get(name) {
                    Some(Reads::Part(takes)) => Ok(*takes),
                    _ => Err(Error::Read(format!(
                        "{pattern}: nothing says what ?{name} takes"
                    ))),
                })
                .collect::<Result<Vec<_>, _>>()?;
            let read = unread(pattern, &|name| {
                !kept.iter().chain(&carried).any(|held| held == name)
                    && inside.iter().filter(|other| *other == name).count() == 1
            });
            // A run the rule names once here and otherwise only as what
            // a premise reads a member of.
            let members: Vec<String> = kept
                .iter()
                .zip(&takes)
                .filter(|(name, takes)| {
                    let here = inside.iter().filter(|other| other == name).count();
                    let read = rule
                        .when
                        .iter()
                        .filter(|member| reads_member_of(&member.form, name))
                        .count();
                    matches!(takes, Takes::Many | Takes::Set)
                        && here == 1
                        && read > 0
                        && self.uses.get(*name).copied().unwrap_or(0) == here + read
                })
                .map(|(name, _)| name.clone())
                .collect();
            let said = Pattern {
                id: named_by(
                    'p',
                    match members.is_empty() {
                        true => format!("{pattern}\n{read}\n{kept:?}\n{each}"),
                        false => format!("{pattern}\n{read}\n{kept:?}\n{each}\n{members:?}"),
                    },
                ),
                word: word.to_string(),
                tree: pattern.clone(),
                read,
                kept,
                takes,
                each,
                members,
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
                // A run read member by member is read where the premise
                // that reads a member stands.
                if said.members.contains(name) {
                    self.members
                        .insert(name.clone(), (holder.clone(), said.part(at)));
                    continue;
                }
                let part = Syntax::Variable(name.clone());
                let part = match nothing.contains(name) {
                    true => phase::apply("option", vec![part]),
                    false => part,
                };
                reads.push(fact(&holder, &said.part(at), part));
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
        let mut apart: Option<whole::Apart> = None;
        for member in &rule.when {
            if form_premise(&member.form).is_some() {
                continue;
            }
            // A value taken apart by a pattern after a backtick: the
            // engine takes it apart, by the pattern over the value a
            // form is kept as.
            if let Some((name, pattern)) = taken_apart(&member.form) {
                let (by, added) = apart
                    .get_or_insert_with(|| whole::Apart::of(rule))
                    .by(pattern)?;
                premises.push(phase::apply_parts(
                    Syntax::Variable(name.to_string()),
                    "=",
                    by,
                ));
                premises.extend(added);
                continue;
            }
            self.premise(&member.form)?;
            // A member of a run kept member by member is a fact of the
            // form.
            if let Some((holder, relation, member)) = self.member_kept(&member.form) {
                let read = fact(&holder, &relation, member);
                premises.push(match folds {
                    true => placed(&read, session.clone()),
                    false => read,
                });
                continue;
            }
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
                (Some((word, into)), _) => {
                    if let Some(into) = into {
                        self.holds.entry(into.to_string()).or_insert(match word {
                            "distinct" => Reads::Gathered,
                            _ => Reads::Other,
                        });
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
                    let mut shape = Lowering::of(&helper);
                    fitting.extend(shape.rule(&helper, survey)?);
                    self.patterns.append(&mut shape.patterns);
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
            let head = self.conclusion(&member.form)?;
            let mut items = vec![head];
            items.extend(premises.iter().cloned());
            rules.push((phase::apply(Kind::Deduce.word(), items), needed.clone()));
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

    /// A conclusion as it is lowered: a template of a relation of the
    /// author's own is the value it builds, and what is concluded by one
    /// of the notation's own relations is what fills its template, or
    /// the value written where it has none. Nothing of it says which
    /// rule concludes it.
    fn conclusion(&mut self, conclusion: &Syntax) -> Result<Syntax, Error> {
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
        if label == REWRITE {
            return Err(rewrite(conclusion));
        }
        let template = held(written);
        if template.is_none() && quoted(written) {
            return Err(unsupported(format!(
                "{conclusion}: a backtick inside a value (a template is the whole value)"
            )));
        }
        let Some(conclusion) = Conclusion::of(label) else {
            // A relation of the author's own is read by other rules, so
            // its value is built by the engine.
            let value = match template {
                Some(template) => self.template(template)?,
                None => written.clone(),
            };
            return Ok(fact(subject, label, value));
        };
        if !self.concludes.contains(&conclusion) {
            self.concludes.push(conclusion);
        }
        let Some(template) = template else {
            return Ok(fact(
                subject,
                conclusion.concluded(),
                record(vec![("is", written.clone())], None),
            ));
        };
        // A template is filled outside the engine, by the notation's
        // own filling: the rule concludes what fills it.
        let mut rows = Vec::new();
        self.filled(template, false, &mut rows)?;
        let mut inside = Vec::new();
        template.variables(&mut inside);
        let mut head = Head {
            key: String::new(),
            template: as_sets(template, &|name| {
                self.holds.get(name) == Some(&Reads::Gathered)
            }),
            concluded: Vec::new(),
            reads: Vec::new(),
            rows,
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
            } else if let Some(reads) = self.holds.get(&name)
                && !head.concluded.contains(&name)
            {
                head.concluded.push(name);
                head.reads.push(*reads);
            }
        }
        head.key = named_by(
            'h',
            format!(
                "{template}\n{:?}\n{:?}\n{:?}",
                head.concluded, head.carried, head.ways
            ),
        );
        let mut fields = vec![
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

    /// Walk the pattern `node` for what each of its variables takes, as
    /// the notation's matcher binds it ([`crate::pattern::matches_in`]):
    /// `repeated` where `node` is written after `...`, to match each
    /// part not named. What the matcher fits no form by, or lets be
    /// without matching it, is refused here, naming it.
    fn surveyed(&mut self, node: &Syntax, repeated: bool) -> Result<(), Error> {
        match node {
            Syntax::Variable(name) => {
                let takes = match repeated {
                    true => Takes::Many,
                    false => Takes::One,
                };
                self.take(name, takes, node)
            }
            Syntax::Blank | Syntax::Reference(_) | Syntax::Constant(_) => Ok(()),
            Syntax::Application(operator, operand) => {
                if node.applies() == Some(QUASIQUOTE) {
                    return Err(Error::Refused(format!(
                        "{node}: a backtick inside a pattern, which is itself syntax after a \
                         backtick"
                    )));
                }
                self.surveyed(operator, repeated)?;
                let items: Vec<&Syntax> = operand.items.iter().collect();
                self.surveyed_run(&items, repeated, Among::Call, node)?;
                operand
                    .terms
                    .values()
                    .try_for_each(|term| self.surveyed(term, repeated))
            }
            Syntax::Tuple(items) => {
                let items: Vec<&Syntax> = items.iter().collect();
                self.surveyed_run(&items, repeated, Among::List, node)
            }
            Syntax::Map(entries) if crate::select::is_set(node) => {
                let members: Vec<&Syntax> = entries.iter().map(|(_, member)| member).collect();
                self.surveyed_run(&members, repeated, Among::Set, node)
            }
            Syntax::Map(entries) => {
                for (key, value) in entries {
                    if !dots(key) {
                        self.surveyed(key, repeated)?;
                        self.surveyed(value, repeated)?;
                        continue;
                    }
                    match value {
                        Syntax::Variable(_) if repeated => return Err(nested(node)),
                        Syntax::Variable(name) => self.take(name, Takes::Row, node)?,
                        Syntax::Blank => {}
                        other => {
                            return Err(Error::Refused(format!(
                                "{node}: `... {other}` among the entries of a struct in a \
                                 pattern. The matcher lets the entries a struct does not name \
                                 be, so nothing would be matched by {other}: write `... _`, or \
                                 `... ?rest` to take them"
                            )));
                        }
                    }
                }
                Ok(())
            }
        }
    }

    /// [`surveyed`](Self::surveyed), of a run of parts: those of a list,
    /// the members of a set, or the parts of a call,
    /// whose first rest that is a variable takes its named parts too.
    fn surveyed_run(
        &mut self,
        parts: &[&Syntax],
        repeated: bool,
        mut of_what: Among,
        of: &Syntax,
    ) -> Result<(), Error> {
        for part in parts {
            let Some(rest) = rest_of(part) else {
                self.surveyed(part, repeated)?;
                continue;
            };
            if repeated {
                return Err(nested(of));
            }
            match rest {
                Syntax::Variable(name) => match of_what {
                    Among::Set => self.take(name, Takes::Set, rest)?,
                    Among::List => self.take(name, Takes::Many, rest)?,
                    Among::Call => {
                        self.take(name, Takes::Many, rest)?;
                        self.take(name, Takes::Row, rest)?;
                        of_what = Among::List;
                    }
                },
                Syntax::Blank if of_what == Among::Call => of_what = Among::List,
                Syntax::Blank => {}
                other => self.surveyed(other, true)?,
            }
        }
        Ok(())
    }

    /// Check the template `node` of a conclusion the driver fills, by
    /// the notation's own filling ([`crate::pattern::fill_in`]): what
    /// that filling refuses whatever form the rule is used on is refused
    /// here, where the rule is read. `repeated` where `node` is written
    /// after `...`; the variables written as the entries a struct does
    /// not name are noted in `rows`.
    fn filled(&self, node: &Syntax, repeated: bool, rows: &mut Vec<String>) -> Result<(), Error> {
        match node {
            Syntax::Variable(name) => match self.holds.get(name) {
                Some(_) => Ok(()),
                // A variable only the templates name is the expansion's
                // own, new at each use of the rule. One named once joins
                // nothing.
                None if self.templated.get(name).copied().unwrap_or(0) < 2 => {
                    Err(Error::Refused(format!(
                        "the expansion of a rule about syntax names ?{name} once, and no part \
                         of its pattern is ?{name}. A variable that only the expansion names \
                         is new at each use of the rule, and one named once joins nothing: it \
                         is a variable of the pattern misspelt, or a part that `_` says"
                    )))
                }
                None => Ok(()),
            },
            Syntax::Blank | Syntax::Reference(_) | Syntax::Constant(_) => Ok(()),
            Syntax::Application(operator, operand) => {
                if node.applies() == Some(QUASIQUOTE) {
                    return Err(Error::Refused(format!(
                        "{node}: a backtick inside a template, which is itself syntax after a \
                         backtick"
                    )));
                }
                self.filled(operator, repeated, rows)?;
                let items: Vec<&Syntax> = operand.items.iter().collect();
                self.filled_run(&items, repeated, node, rows)?;
                operand
                    .terms
                    .values()
                    .try_for_each(|term| self.filled(term, repeated, rows))
            }
            Syntax::Tuple(items) => {
                let items: Vec<&Syntax> = items.iter().collect();
                self.filled_run(&items, repeated, node, rows)
            }
            Syntax::Map(entries) if crate::select::is_set(node) => {
                let members: Vec<&Syntax> = entries.iter().map(|(_, member)| member).collect();
                self.filled_run(&members, repeated, node, rows)
            }
            Syntax::Map(entries) => {
                for (key, value) in entries {
                    if !dots(key) {
                        self.filled(key, repeated, rows)?;
                        self.filled(value, repeated, rows)?;
                        continue;
                    }
                    match value {
                        Syntax::Variable(name) => match self.holds.get(name) {
                            Some(Reads::Part(Takes::Row | Takes::ManyRow)) => {}
                            Some(Reads::Other) => rows.push(name.clone()),
                            held => {
                                return Err(Error::Refused(format!(
                                    "{node}: `... ?{name}` among the entries of a struct, where \
                                     ?{name} holds {}. What stands there is the named parts a \
                                     pattern took by `... ?rest`, or a run of entries, `... \
                                     {{?key ?value}}`",
                                    holding(held)
                                )));
                            }
                        },
                        // A run of entries, `... {?key ?value}`.
                        Syntax::Map(pair)
                            if !crate::select::is_set(value)
                                && matches!(pair.as_slice(), [(key, _)] if !dots(key)) =>
                        {
                            self.repeat(value, repeated, node, rows)?;
                        }
                        other => {
                            return Err(Error::Refused(format!(
                                "{node}: `... {other}` among the entries of a struct in a \
                                 template. What stands there is the named parts a pattern took \
                                 by `... ?rest`, or a run of entries, `... {{?key ?value}}`"
                            )));
                        }
                    }
                }
                Ok(())
            }
        }
    }

    /// [`filled`](Self::filled), of a run of parts.
    fn filled_run(
        &self,
        parts: &[&Syntax],
        repeated: bool,
        of: &Syntax,
        rows: &mut Vec<String>,
    ) -> Result<(), Error> {
        for part in parts {
            match rest_of(part) {
                None => self.filled(part, repeated, rows)?,
                // `...` with nothing after it is `... _`.
                Some(Syntax::Blank) => {
                    return Err(Error::Refused(format!(
                        "{of}: `...` with nothing after it in a template repeats nothing"
                    )));
                }
                Some(rest) => self.repeat(rest, repeated, of, rows)?,
            }
        }
        Ok(())
    }

    /// Check `rest`, written after `...` in the template `of`: it is
    /// filled once for each of what its variables took, so one of them
    /// has to hold several parts.
    fn repeat(
        &self,
        rest: &Syntax,
        repeated: bool,
        of: &Syntax,
        rows: &mut Vec<String>,
    ) -> Result<(), Error> {
        if repeated {
            return Err(Error::Refused(format!(
                "{of}: `...` inside a template that is itself written after `...`. A repeat is \
                 filled once for each of what its variables took, and the outer one takes all \
                 of them, so the inner one would repeat nothing"
            )));
        }
        let mut names = Vec::new();
        rest.variables(&mut names);
        let several = names.iter().any(|name| {
            matches!(
                self.holds.get(name),
                Some(
                    Reads::Part(Takes::Many | Takes::Set | Takes::ManyRow)
                        | Reads::Gathered
                        | Reads::Other
                )
            )
        });
        if !several {
            return Err(Error::Refused(match rest {
                Syntax::Variable(name) => format!(
                    "{of}: `... ?{name}` where ?{name} holds {}: it repeats nothing",
                    holding(self.holds.get(name))
                ),
                other => format!(
                    "{of}: `... {other}` repeats nothing: no variable in it took several parts"
                ),
            }));
        }
        match rest {
            Syntax::Variable(_) => Ok(()),
            other => self.filled(other, true, rows),
        }
    }

    /// The value the template `node` builds.
    fn template(&mut self, node: &Syntax) -> Result<Syntax, Error> {
        if fixed(node, true) {
            return Ok(quote(node));
        }
        match node {
            Syntax::Variable(name) => match self.holds.get(name) {
                Some(Reads::Part(Takes::One) | Reads::Gathered | Reads::Other) => Ok(node.clone()),
                Some(Reads::Part(_)) => Err(unsupported(format!(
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
                                rest =
                                    Some(self.spliced(value, &[Reads::Part(Takes::Row)], node)?);
                                continue;
                            }
                            named.push((key.as_str(), self.template(value)?));
                        }
                        (list(Vec::new(), None), record(named, rest))
                    }
                    None => {
                        let items = self.built(
                            operand.items.iter().collect(),
                            &[Reads::Part(Takes::Many)],
                            node,
                        )?;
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
                let Run { before, rest, .. } = run(parts).closed(node)?;
                let entries = match (before.is_empty(), rest) {
                    (true, Some(Some(rest))) => self.spliced(
                        rest,
                        &[
                            Reads::Part(Takes::Many),
                            Reads::Part(Takes::Set),
                            Reads::Gathered,
                            Reads::Other,
                        ],
                        node,
                    )?,
                    _ => {
                        let rest = match rest {
                            Some(Some(rest)) => {
                                Some(self.spliced(rest, &[Reads::Part(Takes::Many)], node)?)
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
                        rest = Some(self.spliced(value, &[], node)?);
                        continue;
                    }
                    pairs.push(list(vec![self.template(key)?, self.template(value)?], None));
                }
                Ok(kept("map", vec![("entries", list(pairs, rest))]))
            }
            Syntax::Tuple(items) => {
                let items =
                    self.built(items.iter().collect(), &[Reads::Part(Takes::Many)], node)?;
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
        let Run { before, rest, .. } = run(parts).closed(of)?;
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
            held => Err(unsupported(format!(
                "{of}: `... ?{name}` where ?{name} holds {}, in a template of a relation of the \
                 rule's own, whose value the engine builds,",
                holding(held)
            ))),
        }
    }
}

/// What a run of parts is of, as a pattern says it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Among {
    /// The parts of a call, whose first rest takes its named parts too.
    Call,
    /// The parts of a list, or of a call after such a rest.
    List,
    /// The members of a set.
    Set,
}

/// What a variable holds, as a refusal says it.
fn holding(held: Option<&Reads>) -> &'static str {
    match held {
        Some(Reads::Part(Takes::One)) => "one form",
        Some(Reads::Part(Takes::Many)) => "the parts of a list or of a call",
        Some(Reads::Part(Takes::Set)) => "the members of a set",
        Some(Reads::Part(Takes::Row)) => "the named parts of a struct",
        Some(Reads::Part(Takes::ManyRow)) => "the parts of a call",
        Some(Reads::Gathered) => "the set a premise gathers",
        Some(Reads::Other) => "what a premise that is no pattern binds",
        None => "nothing, being a variable only a template names",
    }
}

/// The refusal of `...` inside a pattern written after `...`.
fn nested(of: &Syntax) -> Error {
    Error::Refused(format!(
        "{of}: `...` inside a pattern that is itself written after `...`. The matcher takes one \
         form for each variable of a pattern it repeats, so no form fits"
    ))
}

/// The set that says `... ?name`: the members `name` holds.
fn members_of(name: &Syntax) -> Syntax {
    Syntax::Map(vec![(Syntax::Reference(String::new()), rest(name.clone()))])
}

/// Each of `parts`, a run, by `each`, but `... form`, which stands as
/// written.
fn run_by(parts: &[Syntax], each: &dyn Fn(&Syntax) -> Syntax) -> Vec<Syntax> {
    parts
        .iter()
        .map(|part| match rest_of(part) {
            Some(_) => part.clone(),
            None => each(part),
        })
        .collect()
}

/// `template` with each variable `sets` says holds a set written, where
/// it stands as one form, as the set of its members, `#{... ?name}`.
/// After `...` it stands as written: there it is the members.
pub(super) fn as_sets(template: &Syntax, sets: &dyn Fn(&str) -> bool) -> Syntax {
    let each = |part: &Syntax| as_sets(part, sets);
    match template {
        Syntax::Variable(name) if sets(name) => members_of(template),
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(as_sets(operator, sets)),
            Parameters {
                items: run_by(&operand.items, &each),
                terms: operand
                    .terms
                    .iter()
                    .map(|(label, term)| (label.clone(), as_sets(term, sets)))
                    .collect(),
            },
        ),
        Syntax::Tuple(items) => Syntax::Tuple(run_by(items, &each)),
        Syntax::Map(entries) if crate::select::is_set(template) => {
            let members: Vec<Syntax> = entries.iter().map(|(_, member)| member.clone()).collect();
            Syntax::Map(
                run_by(&members, &each)
                    .into_iter()
                    .map(|member| (Syntax::Reference(String::new()), member))
                    .collect(),
            )
        }
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| match dots(key) {
                    true => (key.clone(), value.clone()),
                    false => (as_sets(key, sets), as_sets(value, sets)),
                })
                .collect(),
        ),
        other => other.clone(),
    }
}

/// `pattern` with `_` for each variable `drop` names, wherever the
/// matcher takes a form by the one exactly as by the other: a variable
/// that stands for one form, and one after `...` among the parts of a
/// call or a list or the members of a set. A key of a map and what
/// follows `...` among a map's entries stand as written: there a
/// variable and `_` are matched differently.
fn unread(pattern: &Syntax, drop: &dyn Fn(&str) -> bool) -> Syntax {
    match pattern {
        Syntax::Variable(name) if drop(name) => Syntax::Blank,
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(unread(operator, drop)),
            Parameters {
                items: operand
                    .items
                    .iter()
                    .map(|item| unread(item, drop))
                    .collect(),
                terms: operand
                    .terms
                    .iter()
                    .map(|(label, term)| (label.clone(), unread(term, drop)))
                    .collect(),
            },
        ),
        Syntax::Tuple(items) => {
            Syntax::Tuple(items.iter().map(|item| unread(item, drop)).collect())
        }
        Syntax::Map(entries) => {
            let set = crate::select::is_set(pattern);
            Syntax::Map(
                entries
                    .iter()
                    .map(|(key, value)| match set || !dots(key) {
                        true => (key.clone(), unread(value, drop)),
                        false => (key.clone(), value.clone()),
                    })
                    .collect(),
            )
        }
        other => other.clone(),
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
