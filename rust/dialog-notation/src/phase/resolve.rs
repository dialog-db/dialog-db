//! Resolving: each short name of a core form replaced by what its claim
//! declares, giving the primitive form, and for each use, what it
//! referred to and which part it produced (`guide/src/definitions.md`,
//! "Resolving and inlining").
//!
//! ```clj
//! (?item :grocery/done ?done)
//! ; resolves, through
//! ; (concept :grocery/done :the demo.grocery/done :as boolean), to
//! (_ claim-one {:the :demo.grocery/done :of ?item :is (boolean ?done)})
//! ```
//!
//! - The layer is the claim's, `:channel` for a command; with none, a
//!   read is of any layer, `_`, a write of an `induce` names `:memory`,
//!   the primary, where the engine puts a write that names no layer, and
//!   a deduction takes the layer of what it was deduced from, `_`. A
//!   layer the author wrote is kept.
//! - A fact an `induce` asserts or retracts names one layer: `_` there is
//!   refused, [`Error::Unplaced`]. A layer named by a constant is one
//!   whose name says it is a layer, `memory:`, `session:` or `channel:`
//!   or a name under one of them: any other names no layer, which the
//!   engine refuses a rule for at install, and is refused here, read or
//!   written, [`Error::UnknownLayer`].
//! - The relation is `claim-one` or `claim-many`, as the claim's
//!   cardinality says.
//! - A read types a variable or a hole by the claim, `(boolean ?done)`;
//!   a constant carries its own type, and a write's value is what binds
//!   it.
//! - A record is one value (the maintainer, 2026-12-06: "it is spelled
//!   as one value so it should be stored as such"). A read of one names
//!   the members it wants and holds others, `{:done false ... _}`;
//!   `(option ?x)` reads a member that may be missing.
//! - A keyed collection's entry is a relation of the collection's
//!   domain at the key: `{:domain :app.list.item :name ?position}`.
//! - Every fact names its entity. One written as its relation and its
//!   value, of any claim, a command's among them, is given the entity
//!   the two derive before anything else here, with the derivation of it
//!   a premise ([`super::subject`]). A premise may leave its entity out, `(:todo/toggle!
//!   {:item ?todo})`, read as `(_ :todo/toggle! {:item ?todo})`, of any
//!   claim; any other fact still written with no entity, a retract, is
//!   refused, [`Error::Subjectless`], or [`Error::Undeclared`] where no
//!   claim declares its relation.
//! - The derivation of an invocation, `({:relation :todo/create
//!   :payload {…}} entity-from ?invocation)`, names its relation by its
//!   short name; it resolves to the attribute of the claim the payload
//!   fits, and the payload is typed as the write's value is
//!   ([`super::claim::invocation`]):
//!
//!   ```clj
//!   (induce {:when   #{({:relation :todo/create :payload {:list list:home
//!                        :title "Buy milk" :position "a"}} entity-from ?invocation)}
//!            :assert #{(?invocation :todo/create
//!                        {:list list:home :title "Buy milk" :position "a"})}})
//!   ; resolves to
//!   (induce {:when   #{({:relation :app.todo/create :payload {:list list:home
//!                        :title "Buy milk" :position "a"}} entity-from ?invocation)}
//!            :assert #{(:channel claim-one
//!                        {:the :app.todo/create :of ?invocation
//!                         :is {:list list:home :title "Buy milk" :position "a"}})}})
//!   ```
//!
//! - A relation is named by a keyword; one named by a variable is
//!   refused.
//! - Formulas and constraints are kept as they are written, but for a
//!   fact an `=` constraint's value holds, a handler in markup: it is
//!   resolved as a fact a rule writes is, in its place ([`sends`]):
//!
//!   ```clj
//!   (?view = [:input {:onchange (?invocation :grocery/toggle {:item ?item})}])
//!   ; resolves to
//!   (?view = [:input {:onchange (:channel claim-one
//!                                 {:the :demo.grocery/toggle :of ?invocation
//!                                  :is {:item ?item}})}])
//!   ```
//!
//! A refusal says the part of the form as written it is about.

use std::cell::LazyCell;
use std::collections::BTreeSet;

use dialog_corpus::Value;

use crate::compile::ENGINE_FORMULAS;
use crate::syntax::Syntax;
use crate::written::Segment;
use crate::{Error, Instead};

use super::claim::{Claim, Field, Relations, Type};
use super::compile::key_name;
use super::core::{Core, Kind, Member};
use super::place::Places;
use super::primitive::{Definition, Fact, Premise, Selector, The};
use super::{
    Refusal, Refusals, fact_parts, formula_parts, is_fact, keyword, listing, member, option, typed,
    written_type,
};
use crate::primitive::{QUASIQUOTE, QUOTE, TYPED};

/// A use of a short name: the name written, what it referred to, its
/// arguments where it is a concept's, and the part of the core form it
/// produced.
#[derive(Clone, Debug, PartialEq)]
pub struct Use {
    /// The name as written, `:grocery/toggle`.
    pub name: Syntax,
    /// What it referred to: `claim:` or `concept:` and the reference of
    /// the form that declared it.
    pub refers: Vec<String>,
    /// The set and the place in it of the part it produced: `[:when 0]`.
    pub produced: (String, usize),
    /// Where inside that part, for a send inside a value, a handler in
    /// markup: the part of the constraint, `2` for its value, then each
    /// place in the markup down to the attribute that holds it, `[2 1 1
    /// :onchange]`. Empty for a use that produced the whole part.
    pub inside: Vec<Syntax>,
    /// The record a use of a concept names.
    pub args: Option<Syntax>,
}

impl Use {
    /// The use, printed: `{:name :grocery/toggle :refers claim:… :produced
    /// [:when 0]}`, or, for a handler, `:produced [:when 1 2 1 1 :onchange]`.
    pub fn form(&self) -> Syntax {
        let refers = match self.refers.as_slice() {
            [one] => Syntax::Reference(one.clone()),
            several => Syntax::Tuple(
                several
                    .iter()
                    .map(|refers| Syntax::Reference(refers.clone()))
                    .collect(),
            ),
        };
        let mut entries = vec![
            (Syntax::Reference("name".into()), self.name.clone()),
            (Syntax::Reference("refers".into()), refers),
            (
                Syntax::Reference("produced".into()),
                Syntax::Tuple(
                    [
                        keyword(&self.produced.0),
                        Syntax::Constant(Value::UnsignedInt((self.produced.1 as u64).into())),
                    ]
                    .into_iter()
                    .chain(self.inside.iter().cloned())
                    .collect(),
                ),
            ),
        ];
        if let Some(args) = &self.args {
            entries.push((Syntax::Reference("args".into()), args.clone()));
        }
        Syntax::Map(entries)
    }
}

/// What resolving a core form gives.
#[derive(Clone, Debug, PartialEq)]
pub struct Resolved {
    /// The primitive form.
    pub primitive: Definition,
    /// The uses, in the order of the sets and their members.
    pub uses: Vec<Use>,
    /// What to say of it that does not refuse it ([`unmet`]).
    pub(crate) warnings: Vec<String>,
}

/// How a fact is used.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Role {
    /// Read, among the premises or under `(unless …)`.
    Read,
    /// Asserted by an `induce`.
    Write,
    /// Retracted by an `induce`: a value is taken back whatever type the
    /// claim gives it, since what is stored may be what a peer, a release
    /// or a rule wrote before the claim said otherwise.
    Retract,
    /// Concluded by a `deduce`.
    Conclude,
}

/// Resolve `core` through the claims `relations` declares: a fact it
/// writes with no subject is given its entity first ([`super::subject`]).
///
/// Of a core form with several problems this is the refusal of the one
/// written first; a check of a document says each.
pub fn resolve(core: &Core, relations: &Relations) -> Result<Resolved, Refusal> {
    resolve_whole(core, relations, Judged::Whole).map_err(Refusals::first)
}

/// What of a core form is judged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Judged {
    /// Each part, and what they say together.
    Whole,
    /// Each part by itself: of a view whose handlers are refused, as what
    /// its premises say together is what a handler is refused for.
    Parts,
}

/// [`resolve`], a core form with several problems being refused with each
/// of them, the same ones in every order its parts are written in
/// ([`Refusals`]).
pub(crate) fn resolve_whole(
    core: &Core,
    relations: &Relations,
    judged: Judged,
) -> Result<Resolved, Refusals> {
    let given = super::subject::given(core);
    resolve_given(&given.core, relations, judged)
        .and_then(|mut resolved| {
            if core.kind.once() {
                super::subject::settle(&mut resolved.primitive, core)?;
            }
            // What a rule deduces is stored nowhere, so it has no place to say.
            if judged == Judged::Whole && core.kind != Kind::Deduce {
                let unplaced = core.assert.iter().filter_map(|member| {
                    let error = super::core::unplaced(&member.form)?;
                    Some((member.written(&[]), error))
                });
                Refusals::gathered(unplaced.collect())?;
            }
            Ok(resolved)
        })
        .map_err(|refusals| refusals.said(&|error| given.said(error)))
}

/// [`resolve`] of what an author wrote, which says which of the values it
/// reads and writes may be missing ([`super::optional`]). A rule the
/// notation makes for a fold reads what is there, and says nothing of it.
///
/// Of a core form with several problems this is the refusal of the one
/// written first; a check of a document says each.
pub fn resolve_written(core: &Core, relations: &Relations) -> Result<Resolved, Refusal> {
    resolve_written_whole(core, relations, Judged::Whole).map_err(Refusals::first)
}

/// [`resolve_written`], a core form with several problems being refused with
/// each of them ([`Refusals`]).
pub(crate) fn resolve_written_whole(
    core: &Core,
    relations: &Relations,
    judged: Judged,
) -> Result<Resolved, Refusals> {
    let premises: Vec<&Syntax> = core.when.iter().map(|member| &member.form).collect();
    let premise = |(at, error): (usize, Error)| (core.when[at].written(&[]), error);
    let written = |(at, error): (usize, Error)| {
        let value = core.assert[at].written(&[Segment::Item(1)]);
        (value, error)
    };
    let unsaid = super::optional::unsaid(&premises, relations);
    let unfit = super::optional::unfit(core, relations);
    let mut said: Vec<Refusal> = unsaid.into_iter().map(premise).collect();
    said.extend(unfit.into_iter().map(written));
    let unmarked = super::optional::unmarked_written(core, relations);
    said.extend(unmarked.into_iter().map(|(asserts, at, error)| {
        let facts = if asserts { &core.assert } else { &core.retract };
        let whole = super::subjectless(&facts[at].form);
        let value: &[Segment] = if whole { &[] } else { &[Segment::Item(1)] };
        (facts[at].written(value), error)
    }));
    let present = &super::optional::present(core);
    let resolved = Refusals::beside(said, resolve_whole(present, relations, judged))?;
    if judged == Judged::Whole {
        let keys: Vec<&Syntax> = core.keys.iter().map(|(_, value)| value).collect();
        let unbound = super::optional::unbound(&premises, &keys);
        let mut refused: Vec<Refusal> = unbound.into_iter().map(premise).collect();
        if let Some(error) = super::optional::writes_nothing(present) {
            let first = present.assert.iter().chain(&present.retract).next();
            refused.push((first.map_or(Vec::new(), |fact| fact.written(&[])), error));
        }
        Refusals::gathered(refused)?;
    }
    Ok(resolved)
}

/// [`resolve`], where every fact `core` asserts names its entity.
fn resolve_given(core: &Core, relations: &Relations, judge: Judged) -> Result<Resolved, Refusals> {
    let narrowed = narrowed_records(core, relations);
    let core = narrowed.as_ref().unwrap_or(core);
    let mut layers = AnyLayer::of_core(core);
    let placed = layers.placed_in(core, relations);
    let core = placed.as_ref().unwrap_or(core);
    let mut uses = Vec::new();
    let mut primitive = Definition {
        kind: core.kind,
        when: Vec::new(),
        unless: Vec::new(),
        assert: Vec::new(),
        retract: Vec::new(),
        keys: core.keys.clone(),
    };
    let demanded = demands(core, relations);
    let guards = guards(core, relations);
    // What each premise of `:when` that reads a claim is a value of.
    let mut read_as: Vec<(usize, Type)> = Vec::new();
    // A number written out that a comparison sets against a variable read
    // as a float is spelled as that float type's nearest value, which is
    // what Dialog-DB compares it as (`super::view::compared_nearest`).
    let forms = |members: &[Member]| -> Vec<Syntax> {
        members.iter().map(|member| member.form.clone()).collect()
    };
    let when = forms(&core.when);
    let types = match super::view::compares_a_number(&when)
        || core
            .unless
            .iter()
            .any(|fact| super::view::compares_a_number(&forms(fact)))
        || (!demanded.asked.is_empty()
            && when
                .iter()
                .any(|form| taken_apart(form).is_some() || coalesced(form).is_some()))
    {
        true => super::view::bound_types(&when, relations),
        false => std::collections::BTreeMap::new(),
    };
    let negated: Vec<Member> = core.unless.iter().flatten().cloned().collect();
    // Which premise of `unless` each of them is of: a use names that, and a
    // fact of several relations is one.
    let premise_of: Vec<usize> = core
        .unless
        .iter()
        .enumerate()
        .flat_map(|(at, fact)| fact.iter().map(move |_| at))
        .collect();
    let mut resolved_negated = Vec::new();
    // Each premise is read by itself, so each refused is said.
    let mut refused: Vec<Refusal> = Vec::new();
    for (set, members, into) in [
        ("when", &core.when, &mut primitive.when),
        ("unless", &negated, &mut resolved_negated),
    ] {
        let mut read = |at: usize, member: &Member| -> Result<Premise, Refusal> {
            let near = super::view::compared_nearest(&member.form, &types).map(|form| Member {
                form,
                ..member.clone()
            });
            let member = near.as_ref().unwrap_or(member);
            let (mut premise, used, kind) = narrowed_premise(member, relations, &demanded, &types)?;
            if let Premise::Fact(fact) = &mut premise {
                let stands = match set {
                    "unless" => Stands::Unless,
                    _ => Stands::Holds,
                };
                layers.name(fact, member, stands)?;
            }
            if let (Premise::Fact(fact), Some(kind), "when") = (&mut premise, kind, set) {
                fact.is = guarded(&fact.is, &kind, &guards, Guard::Open);
                read_as.push((at, kind));
            }
            let premise = match set {
                "when" => typed_coalesce(premise, &when, &demanded, &types)
                    .map_err(|error| (member.written(&[]), error))?,
                _ => premise,
            };
            let (premise, sent) = sends(premise, member, relations)?;
            if !sent.is_empty() && set == "unless" {
                return Err((
                    member.written(&[]),
                    Error::Refused(format!(
                        "{} holds a handler under `unless`, which binds nothing: markup is \
                         bound in `:when`",
                        member.form
                    )),
                ));
            }
            for mut used in used.into_iter().chain(sent) {
                used.produced = (set.into(), at);
                uses.push(used);
            }
            Ok(premise)
        };
        for (at, member) in members.iter().enumerate() {
            let at = match set {
                "unless" => premise_of[at],
                _ => at,
            };
            match read(at, member) {
                Ok(premise) => into.push(premise),
                Err(refusal) => refused.push(refusal),
            }
        }
    }
    if refused.is_empty() {
        let mut each = resolved_negated.into_iter();
        for members in &core.unless {
            let premises: Vec<Premise> = each.by_ref().take(members.len()).collect();
            refused.extend(held_together(members, &premises).err());
            primitive.unless.push(premises);
        }
    }
    // What the premises say together is judged once each stands: what a
    // premise refused would have bound is not said to be missing. What is
    // written is read by itself, as a premise is.
    let role = match core.kind {
        Kind::Deduce => Role::Conclude,
        Kind::Induce | Kind::Assert | Kind::Retract => Role::Write,
    };
    let mut warnings = unmet(core, relations);
    let judged = match refused.is_empty() && judge == Judged::Whole {
        true => {
            let found = together(core, &mut primitive, relations).err();
            // What is said of types is the last of them, so nothing else is
            // left unsaid where a rule that ran already has only that.
            let told =
                |refusal: &Refusal| relations.moving() && matches!(refusal.1, Error::Unordered(..));
            let (told, refusals): (Vec<Refusal>, Vec<Refusal>) =
                found.into_iter().flatten().partition(told);
            warnings.extend(told.into_iter().map(|(_, error)| error.to_string()));
            match refusals.is_empty() {
                true => {
                    let guards = Guards {
                        cases: &guards,
                        bound: &demanded.bound,
                        read_as: &read_as,
                    };
                    written_misfits(core, &mut primitive.when, &guards, relations)
                }
                false => refusals,
            }
        }
        false => Vec::new(),
    };
    // Of a rule that writes, each fact says the type itself.
    if core.kind == Kind::Deduce && core.assert.len() > 1 {
        match demanded.met.typed(&demanded.always) {
            Ok(typed) => primitive.when.extend(typed),
            Err(error) => refused.push((Vec::new(), error)),
        }
    }
    for (set, members, into) in [
        ("assert", &core.assert, &mut primitive.assert),
        ("retract", &core.retract, &mut primitive.retract),
    ] {
        for (at, member) in members.iter().enumerate() {
            match concluded(core, set, member, role, relations, &demanded) {
                Ok((mut fact, used)) => {
                    if set == "retract"
                        && let Err(refusal) = layers.name(&mut fact, member, Stands::Retracted)
                    {
                        refused.push(refusal);
                        continue;
                    }
                    uses.extend(used.map(|used| Use {
                        produced: (set.into(), at),
                        ..used
                    }));
                    into.push(fact);
                }
                // What is wrong with one fact written is said once.
                Err(_) if judged.iter().any(|(said, _)| member.holds(said)) => {}
                Err(refusal) => refused.push(refusal),
            }
        }
    }
    refused.extend(judged);
    if refused.is_empty() && judge == Judged::Whole {
        for refusal in several(core, &primitive) {
            match &refusal.1 {
                error @ Error::SeveralWritten(..) if relations.moving() => {
                    warnings.push(error.to_string());
                }
                _ => refused.push(refusal),
            }
        }
        for refusal in gathers_one(core, &primitive) {
            match relations.moving() {
                true => warnings.push(refusal.1.to_string()),
                false => refused.push(refusal),
            }
        }
        if !relations.moving() {
            refused.extend(core.assert.iter().filter_map(unquoted_in_a_list));
        }
    }
    Refusals::gathered(refused)?;
    Ok(Resolved {
        primitive,
        uses,
        warnings,
    })
}

/// The facts of `core`, resolved as `primitive`, that give a relation several
/// values under a name with no star ([`super::compile::several`]).
fn several(core: &Core, primitive: &Definition) -> Vec<Refusal> {
    // What cannot be read is refused where it is compiled.
    let Ok(several) = super::compile::several(primitive) else {
        return Vec::new();
    };
    let parts = |at: usize| fact_parts(&core.assert[at].form);
    let value = |at: usize| core.assert[at].written(&[Segment::Item(1)]);
    let undetermined = several.undetermined.into_iter().filter_map(|(at, hole)| {
        let (subject, relation, _) = parts(at)?;
        let name = relation.to_string();
        let every = starred_fact(&core.assert[at].form, &crate::with_star(&name))?.to_string();
        let subject = subject.map_or("?each".to_string(), ToString::to_string);
        let one = format!("({subject} :app/one (max ?{hole}))");
        let error = Error::SeveralWritten(name, hole, Box::new(Instead { every, one }));
        Some((value(at), error))
    });
    let constants = several.constants.into_iter().filter_map(|(before, at)| {
        let ((_, relation, one), (_, _, two)) = (parts(before)?, parts(at)?);
        let error = Error::TwoWritten(relation.to_string(), one.to_string(), two.to_string());
        Some((value(at), error))
    });
    undetermined.chain(constants).collect()
}

/// The refusal of a name with no quote in what a list that `fact` concludes is
/// of, `(list [?i foo/bar] :by ?t)`. Its rows are laid out by their key before
/// their values are compiled, which is where any other such name is refused.
fn unquoted_in_a_list(fact: &Member) -> Option<Refusal> {
    fn within(value: &Syntax) -> Option<Error> {
        if let Some((row, _)) = crate::view::shape::spread::parts(value) {
            return super::claim::unquoted(None, row).or_else(|| within(row));
        }
        match value {
            Syntax::Tuple(items) => items.iter().find_map(within),
            Syntax::Map(entries) => entries.iter().find_map(|(_, held)| within(held)),
            _ => None,
        }
    }
    let (.., value) = fact_parts(&fact.form)?;
    // A page's names are its own: of elements, and of what they listen for.
    if crate::view::shape::is_view(&value) {
        return None;
    }
    Some((fact.written(&[Segment::Item(1)]), within(&value)?))
}

/// The gathers of `core`, resolved as `primitive`, that have one value to gather
/// ([`super::compile::gathers_one`]).
fn gathers_one(core: &Core, primitive: &Definition) -> Vec<Refusal> {
    let Ok(found) = super::compile::gathers_one(primitive) else {
        return Vec::new();
    };
    let found = found.into_iter().map(|(at, word, gathered)| {
        let of = crate::view::shape::names(&gathered);
        let read = core.when.iter().map(|member| &member.form);
        let starred = starred_of(read, &of);
        let error = Error::GathersOne(word, gathered.to_string(), starred.unwrap_or_default());
        (core.assert[at].written(&[Segment::Item(1)]), error)
    });
    found.collect()
}

/// The premise that gives each value of one of `names` once its relation has a
/// star ([`read_starred`]). Of several the same one is shown in whatever order they
/// are written.
fn starred_of<'a>(premises: impl Iterator<Item = &'a Syntax>, names: &[String]) -> Option<String> {
    premises.filter_map(|form| read_starred(form, names)).min()
}

/// `premise` with the star its relation lacks, where its value reads one of
/// `names`: what gives each value, in place of one.
fn read_starred(premise: &Syntax, names: &[String]) -> Option<String> {
    let (_, relation, value) = fact_parts(premise)?;
    let plain = relation.as_label().filter(|name| !name.contains('*'))?;
    let read = crate::view::shape::names(&value);
    if super::formula_parts(premise).is_some() || !read.iter().any(|name| names.contains(name)) {
        return None;
    }
    let starred = crate::with_star(&format!(":{plain}"));
    starred_fact(premise, &starred).map(|form| form.to_string())
}

/// `error`, a gather of one value ([`Error::GathersOne`]), in the variables of
/// `written`. The rule a gather is lifted into ([`super::fold::lift`]) names what it
/// gathers `?v`, whatever its author names it in `(?n = (count ?t))` or in
/// `(?p :post/tag (count ?n))`.
pub(super) fn gathers_as_written(error: Error, written: &Syntax) -> Error {
    let Error::GathersOne(word, of, line) = &error else {
        return error;
    };
    let Some(operand) = written.operand() else {
        return error;
    };
    let starred = |name: &str| starred_of(operand.items.iter(), &[name.to_string()]);
    // An author may say `?v` too: a line that stands in what they wrote is theirs.
    if of != "?v" || starred(of).is_some_and(|own| own == *line) {
        return error;
    }
    let named = operand.items.iter().find_map(|part| {
        let named = super::fold::names_a_gather(part).filter(|named| named.word == word)?;
        let starred = starred(&named.of).unwrap_or_default();
        let of = Syntax::Variable(named.of.clone()).to_string();
        (starred.is_empty() == line.is_empty()).then_some((of, starred))
    });
    // A fact asked by itself is no head: it is read.
    let asked = || {
        let fact = operand.items.first()?;
        let (_, relation, value) =
            fact_parts(fact).filter(|_| written.applies() == Some(crate::syntax::ASK))?;
        let starred = starred_fact(fact, &crate::with_star(&relation.to_string()))?;
        let mut gathers = crate::view::shape::gathers_of(&value).into_iter();
        let gathered = gathers.find(|gathered| gathered.word == *word)?;
        Some((gathered.of.to_string(), starred.to_string()))
    };
    match named.or_else(asked) {
        Some((of, starred)) => Error::GathersOne(word.clone(), of, starred),
        None => error,
    }
}

/// `fact` under the relation `name`.
fn starred_fact(fact: &Syntax, name: &str) -> Option<Syntax> {
    let (subject, ..) = fact_parts(fact)?;
    let starred = super::keyword(name.trim_start_matches(':'));
    let mut fact = fact.clone();
    let Syntax::Application(operator, operand) = &mut fact else {
        return None;
    };
    match (subject, operand.items.first_mut()) {
        (Some(_), Some(relation)) => *relation = starred,
        _ => **operator = starred,
    }
    Some(fact)
}

/// What is wrong with the parts of `core` taken together, each of its
/// premises being one that is read: `primitive` holds them resolved, and
/// is given the trigger as the attribute it reads.
/// The checks are made one after another, and what the first to refuse
/// refuses is said, each premise of it: what a later one would say may only
/// follow from that.
fn together(
    core: &Core,
    primitive: &mut Definition,
    relations: &Relations,
) -> Result<(), Vec<Refusal>> {
    if let Some(on) = trigger(core, &primitive.when).map_err(|refusal| vec![refusal])? {
        for (key, value) in &mut primitive.keys {
            if key == "on" {
                *value = on.clone();
            }
        }
    }
    if let Some(name) = primitive.key("name")
        && name.as_label().is_none()
        && core.kind == Kind::Deduce
    {
        let error = Error::Unnamed("name".into(), name.to_string());
        return Err(vec![(Vec::new(), error)]);
    }
    if let Some(unread) = unread(&primitive.keys, !primitive.writes_once()) {
        return Err(vec![(Vec::new(), unread)]);
    }
    // Arithmetic whose operands are no one kind of number is refused at
    // the formula, whatever its result flows into.
    let premises: Vec<Syntax> = core.when.iter().map(|member| member.form.clone()).collect();
    let unless: Vec<Syntax> = core
        .unless
        .iter()
        .flatten()
        .map(|member| member.form.clone())
        .collect();
    // Each at the member it is of, one asked as `(unless …)` below too.
    let negates = |form: &Syntax, member: &Member| {
        form.applies() == Some("unless")
            && form
                .operand()
                .is_some_and(|it| it.items == [member.form.clone()])
    };
    let at_members = |found: Vec<(Syntax, Error)>| -> Result<(), Vec<Refusal>> {
        let refused: Vec<Refusal> = found
            .into_iter()
            .map(|(form, error)| {
                let at = core
                    .when
                    .iter()
                    .chain(core.unless.iter().flatten())
                    .find(|member| member.form == form || negates(&form, member))
                    .map(|member| member.written(&[]))
                    .unwrap_or_default();
                (at, error)
            })
            .collect();
        match refused.is_empty() {
            true => Ok(()),
            false => Err(refused),
        }
    };
    at_members(super::view::arithmetic_misfit(
        &premises, &unless, relations,
    ))?;
    // What must not hold is asked too: a hole read under `unless` is one
    // a tied number cannot be read through (`tied_across_number_types`).
    let asked: Vec<Syntax> = premises
        .iter()
        .cloned()
        .chain(core.unless.iter().flatten().map(|member| {
            Syntax::Application(
                Box::new(Syntax::Reference("unless".into())),
                crate::syntax::Parameters {
                    items: vec![member.form.clone()],
                    terms: Default::default(),
                },
            )
        }))
        .collect();
    at_members(tied_across_number_types(&asked, relations))?;
    at_members(tied_to_what_its_read_cannot_hold(&premises, relations))?;
    at_members(tied_to_what_no_unless_holds(&asked, relations))?;
    at_members(super::view::made_of_no_such_value(&asked, relations))?;
    at_members(read_as_disjoint_types(&premises, relations))?;
    at_members(super::view::never_ordered(&asked, relations))?;
    at_members(lists_what_no_read_holds(&asked, relations))
}

/// What `core` writes that its premises, `when` once resolved, give no
/// value its claim takes, each fact of it said by itself; and arithmetic
/// not of one number type. The premises are typed by `guards` here.
fn written_misfits(
    core: &Core,
    when: &mut [Premise],
    guards: &Guards<'_>,
    relations: &Relations,
) -> Vec<Refusal> {
    let forms = |members: &[Member]| -> Vec<Syntax> {
        members.iter().map(|member| member.form.clone()).collect()
    };
    let premises = forms(&core.when);
    let unless: Vec<Syntax> = core.unless.iter().flat_map(|fact| forms(fact)).collect();
    let mut refused = Vec::new();
    // A listed type says which cases it lists, so a write of what it does not
    // list is refused so, before a write of another type. It is judged by
    // what the rule's own text reads, before the reads of a listing are
    // guarded: a claim that is plainly wider is still refused.
    let said = when.to_vec();
    let typed = guards.typed(when);
    for (members, retracted) in [(&core.assert, false), (&core.retract, true)] {
        for member in members {
            let one = claimed_writes(std::slice::from_ref(member), relations);
            // Only a deduction gathers. What else does is refused for that, and
            // no concept is a cure for it.
            let gathers = |write: &ClaimedWrite| !gathered(&write.value, write.claim).is_empty();
            if core.kind != Kind::Deduce && one.iter().any(gathers) {
                continue;
            }
            let misfit = match retracted {
                // What is retracted is typed by no guard, so it is judged as
                // written.
                true => mistyped(&one, &premises, true, &[], relations, |_| true),
                false => unlisted(&one, &said, &premises, relations)
                    .or_else(|| mistyped(&one, &premises, false, &typed, relations, |_| true))
                    .or_else(|| {
                        one.iter().find_map(|write| {
                            let error = read_untyped(write, &premises, relations)?;
                            Some((member.written(&[]), error))
                        })
                    })
                    .or_else(|| unclaimed_write(member, &said, &typed, &premises, relations)),
            }
            .or_else(|| match core.kind {
                Kind::Deduce => None,
                _ => unusable_key(member, &premises, relations)
                    .map(|error| (member.written(&[Segment::Item(1)]), error)),
            });
            refused.extend(misfit);
        }
    }
    // Arithmetic not of one number type is refused where the writes
    // stand: what it makes is often what a write refused is refused for,
    // and one problem is said once.
    if !refused.is_empty() {
        return refused;
    }
    let writes: Vec<Syntax> = core
        .assert
        .iter()
        .chain(&core.retract)
        .map(|member| member.form.clone())
        .collect();
    for (formula, error) in
        super::view::arithmetic_mixed(&premises, &unless, &writes, &[], relations)
    {
        let at = core
            .when
            .iter()
            .chain(core.unless.iter().flatten())
            .chain(&core.assert)
            .chain(&core.retract)
            .find(|member| member.form == formula)
            .map(|member| member.written(&[]))
            .unwrap_or_default();
        refused.push((at, error));
    }
    refused
}

/// `member`, of the `set` of facts `core` writes, resolved, with the use
/// of the relation it names, where it names one by its claim.
fn concluded(
    core: &Core,
    set: &str,
    member: &Member,
    role: Role,
    relations: &Relations,
    demanded: &Demands,
) -> Result<(Fact, Option<Use>), Refusal> {
    if let Some(mut fact) = primitive_fact(member)? {
        if matches!(role, Role::Write | Role::Retract) && fact.layer == Syntax::Blank {
            return Err((
                member.written(&[Segment::Operator]),
                Error::Unplaced(member.form.to_string()),
            ));
        }
        placed(&fact, member)?;
        if set == "assert" {
            conclusion_layer(&mut fact, member, core.kind)?;
        }
        // A primitive fact names the attribute it writes in full: one a
        // view derives into is refused as a write through its claim is.
        // Its retract is let through: it is how a fact an older
        // release stored under the attribute is taken away.
        if role == Role::Write
            && set == "assert"
            && let super::primitive::The::Attribute(attribute) = &fact.the
            && let Some(error) = relations.derived_write(attribute, &member.form)
        {
            return Err((member.written(&[]), error));
        }
        return Ok((fact, None));
    }
    if let Some(pick) = crate::primitive::said_to_fit(&member.form) {
        return Err((
            member.written(&[]),
            Error::Refused(format!(
                "{pick} says `:as` what its value is, and the concept of the relation says that: \
                 leave it out. To pick among the values of one type, read them by a concept of \
                 that type"
            )),
        ));
    }
    if !is_fact(&member.form) {
        let error = match formula_parts(&member.form) {
            // A pick by the name it had.
            Some((_, name, _)) if name.starts_with("claim/") => {
                Error::unknown_formula(&member.form.to_string(), name)
            }
            _ => Error::Refused(format!(
                "{} is no fact: what a rule writes is written `(subject :relation value)`",
                member.form
            )),
        };
        return Err((member.written(&[]), error));
    }
    let role = match (role, set) {
        (Role::Write, "retract") => Role::Retract,
        (role, _) => role,
    };
    // A retract by pattern reads what it takes back, in any layer. One beside
    // premises reads nothing, so it names the layer it is made in.
    if role == Role::Retract
        && !core.when.is_empty()
        && super::applied_layer(&member.form) == Some(&Syntax::Blank)
    {
        return Err((
            member.written(&[Segment::Operator]),
            Error::Unplaced(member.form.to_string()),
        ));
    }
    let (mut fact, used, claim) = resolved(member, relations, role)?;
    // What a rule concludes is stored by no commit, which would compare it
    // through the claim's type, so a variable there keeps the type its
    // premises give it. A number written out has none but the claim's.
    let number = role == Role::Conclude && matches!(fact.is, Syntax::Constant(_));
    if matches!(role, Role::Write | Role::Retract) || number {
        fact.is = through(fact.is, &claim.value);
    }
    if role == Role::Conclude && !claim.concept {
        fact.is = picking(fact.is, &claim.value);
    }
    placed(&fact, member)?;
    if !demanded.met.classes.is_empty() {
        // An entry names its key apart, so what it holds is a value.
        let kind = match (&fact.the, &claim.value) {
            (The::Entry { .. }, Type::Keyed { value, .. }) => value.as_ref(),
            (_, kind) => kind,
        };
        fact.is =
            typed_head(&fact.is, kind, demanded).map_err(|error| (member.written(&[]), error))?;
    }
    if set == "assert" {
        conclusion_layer(&mut fact, member, core.kind)?;
    }
    Ok((fact, Some(used)))
}

/// `is`, what a rule concludes of a relation whose value is `kind`, with what
/// a pick in it has to be said beside it, `(max ?p :by ?r :as (text _))`. The
/// pick chooses among all its rule finds, and the type is asked of the one it
/// chose: what a variable is elsewhere held to where it is read ([`guarded`],
/// [`narrowed`]) would leave the pick the best of those that fit.
fn picking(is: Syntax, kind: &Type) -> Syntax {
    if crate::primitive::picked(&is).is_none() {
        return is;
    }
    let kind = match kind {
        Type::Keyed { value, .. } => value,
        kind => kind,
    };
    let Syntax::Application(operator, mut operand) = is else {
        return is;
    };
    if *kind != Type::Any {
        operand
            .items
            .extend([super::keyword(crate::primitive::FITS), fitting(kind)]);
    }
    Syntax::Application(operator, operand)
}

/// A value of `kind`, any of them, as a pattern: `(text _)`, `(#[:low :mid] _)`,
/// or a record of its members.
fn fitting(kind: &Type) -> Syntax {
    match kind {
        Type::Any | Type::Keyed { .. } => Syntax::Blank,
        Type::Keyword => super::apply("entity", vec![Syntax::Blank]),
        Type::Word(word) => super::apply(word, vec![Syntax::Blank]),
        Type::Enum(_) => super::stated(kind, Syntax::Blank),
        Type::Record(members) => Syntax::Map(
            members
                .iter()
                .map(|(name, field)| {
                    let held = fitting(&field.kind);
                    let held = match field.optional {
                        // Read by a variable, which the stored rule drops.
                        true => super::apply("option", vec![named(held)]),
                        false => held,
                    };
                    (super::keyword(name), held)
                })
                .collect(),
        ),
    }
}

/// `pattern`, a blank or a blank of a type, with a variable for the blank.
fn named(pattern: Syntax) -> Syntax {
    match pattern {
        Syntax::Blank => Syntax::Variable("place".into()),
        Syntax::Application(operator, mut operand) => {
            operand.items = operand.items.into_iter().map(named).collect();
            Syntax::Application(operator, operand)
        }
        other => other,
    }
}

/// The trigger `core` is written with, `:on :todo/toggle!`, as the
/// attribute the premise of `when` reading it reads, `:app.todo/toggle`:
/// resolved through the claims as that premise's relation is, so an
/// effect is stored with the attribute it fires on, whatever short name
/// it was written with (OQ7). `when` is `core`'s `:when`, resolved, one
/// premise a member. A trigger written in full, the attribute, is one a
/// premise reads by any name. A set names several, each resolved so. `:on _`,
/// an effect's, is told from what it reads ([`told`]). `None` where `core`
/// names no trigger.
///
/// A `deduce` fires on nothing, [`Error::Untriggerable`]; a trigger that
/// is no relation is [`Error::Unnamed`], one no premise reads,
/// [`Error::Untriggered`], one they read an entry of,
/// [`Error::EntryTrigger`], and a short name its premises read as two
/// attributes, [`Error::Ambiguous`].
fn trigger(core: &Core, when: &[Premise]) -> Result<Option<Syntax>, Refusal> {
    let Some(on) = core.key("on") else {
        return Ok(None);
    };
    if core.kind == Kind::Deduce {
        return Err((Vec::new(), Error::Untriggerable(on.to_string())));
    }
    if *on == Syntax::Blank {
        return told(core, when).map(Some);
    }
    if let Some(several) = super::members(on) {
        let mut fires = BTreeSet::new();
        for on in &several {
            fires.insert(triggered(core, when, on)?);
        }
        return match fires.is_empty() {
            true => Err((Vec::new(), Error::Unnamed("on".into(), on.to_string()))),
            false => Ok(Some(firing(fires))),
        };
    }
    let fires = triggered(core, when, on)?;
    Ok(Some(keyword(&fires)))
}

/// `relations` as an `:on` names them: one alone, several as a set.
pub(crate) fn firing(relations: BTreeSet<String>) -> Syntax {
    let mut named: Vec<Syntax> = relations.iter().map(|the| keyword(the)).collect();
    match named.len() {
        1 => named.remove(0),
        _ => super::set(named),
    }
}

/// The attribute the premises `when` of `core` read by `on`, a relation its
/// `:on` names, as [`trigger`] says.
fn triggered(core: &Core, when: &[Premise], on: &Syntax) -> Result<String, Refusal> {
    let Some(name) = on.as_label().filter(|name| name.contains('/')) else {
        return Err((Vec::new(), Error::Unnamed("on".into(), on.to_string())));
    };
    let mut read: Vec<&str> = Vec::new();
    let mut entry = false;
    for (member, premise) in core.when.iter().zip(when) {
        let Premise::Fact(fact) = premise else {
            continue;
        };
        let written = fact_parts(&member.form).and_then(|(_, relation, _)| relation.as_label());
        let attribute = match &fact.the {
            The::Attribute(attribute) => attribute,
            The::Entry { domain, key, .. } => {
                entry |= written == Some(name) || is_entry(name, domain, key);
                continue;
            }
            The::Variable(_) => continue,
        };
        if (written == Some(name) || attribute == name) && !read.contains(&attribute.as_str()) {
            read.push(attribute);
        }
    }
    match read.as_slice() {
        [one] => Ok(one.to_string()),
        [] if entry => Err((Vec::new(), Error::EntryTrigger(on.to_string()))),
        [] => Err((Vec::new(), Error::Untriggered(on.to_string()))),
        several => Err((
            Vec::new(),
            Error::Ambiguous(
                on.to_string(),
                several
                    .iter()
                    .map(|attribute| format!(":{attribute}"))
                    .collect(),
            ),
        )),
    }
}

/// What an effect fires on, `:on _`, told from the premises `when` of
/// `core`, in whatever order they are written:
///
/// - the command it reads. A command is there for one round, so nothing else
///   it reads can fire it without the command. Of several commands it is the
///   first by name: they are all there in one round, or the effect does
///   nothing, so which one is asked makes no difference;
/// - each relation it reads, where it reads no command, stored or concluded
///   by rules. An effect fires when all its premises match, whichever fact
///   completes the match.
///
/// Only what must hold counts: nothing under `unless` does, and an optional
/// read, `(?x :r (option ?v))`, only where nothing else is read. One that
/// reads no fact is refused: nothing would fire it. One entry of a
/// collection fires no effect, [`Error::EntryTrigger`].
fn told(core: &Core, when: &[Premise]) -> Result<Syntax, Refusal> {
    let read: Vec<(&Member, &Fact)> = core
        .when
        .iter()
        .zip(when)
        .filter_map(|(member, premise)| match premise {
            Premise::Fact(fact) => Some((member, &**fact)),
            _ => None,
        })
        .filter(|(_, fact)| {
            !matches!(&fact.the, The::Attribute(the) if super::fold::is_folded(the.as_str()))
        })
        .collect();
    let required: Vec<_> = read
        .iter()
        .copied()
        .filter(|(_, fact)| crate::phase::option(&fact.is).is_none())
        .collect();
    let read = if required.is_empty() { read } else { required };
    let commands: BTreeSet<&str> = read
        .iter()
        .filter(|(_, fact)| is_channel(&fact.layer))
        .filter_map(|(_, fact)| match &fact.the {
            The::Attribute(attribute) => Some(attribute.as_str()),
            _ => None,
        })
        .collect();
    if let Some(command) = commands.first() {
        return Ok(keyword(command));
    }
    if read.is_empty() {
        let written = core.assert.first().or(core.retract.first());
        let written = written.map(|member| member.form.to_string());
        return Err((
            Vec::new(),
            Error::Refused(format!(
                "this rule writes {} and has no condition that must be met: give it one, a \
                 command, `(_ :todo/toggle! {{:todo ?todo}})`, or a fact it reads",
                written.unwrap_or_default()
            )),
        ));
    }
    let written = |member: &Member| {
        fact_parts(&member.form).map_or_else(
            || member.form.to_string(),
            |(_, relation, _)| relation.to_string(),
        )
    };
    let mut fires = BTreeSet::new();
    for (member, fact) in read {
        match &fact.the {
            The::Attribute(attribute) => fires.insert(attribute.clone()),
            The::Entry { .. } => {
                return Err((Vec::new(), Error::EntryTrigger(written(member))));
            }
            The::Variable(_) => {
                return Err((Vec::new(), Error::Unnamed("on".into(), written(member))));
            }
        };
    }
    Ok(firing(fires))
}

/// Whether `name`, a relation written in full, is one a premise that reads
/// the entry of `domain` under `key` reads: the entry's own name, or any in
/// the domain where the key is a variable.
fn is_entry(name: &str, domain: &str, key: &Syntax) -> bool {
    let Some((of, entry)) = name.split_once('/') else {
        return false;
    };
    of == domain
        && match key {
            Syntax::Variable(_) | Syntax::Blank => true,
            key => matches!(key_name(key), Ok(Some(key)) if key == entry),
        }
}

/// The attributes of `keys` nothing reads, [`Error::Unread`], on a form that
/// is a `rule` or writes once ([`Definition::writes_once`]). A rule that
/// writes fires on its `:on`, and the `deduce` a concept is says its relation
/// as its `:name`, which a rule that writes is refused with where it is
/// compiled ([`Error::NameWithin`]); a form that writes once is neither. A layer is part of a fact, so `:in` beside the facts says nothing
/// of either. All of them are named, sorted, so the order they are written in
/// changes nothing. A `:description` that is text is let through: it is what a
/// comment on the form says, which is for whoever reads the document.
fn unread(keys: &[(String, Syntax)], rule: bool) -> Option<Error> {
    let read = |key: &str, value: &Syntax| match key {
        "description" => matches!(value, Syntax::Constant(Value::String(_))),
        "name" | "on" => rule,
        _ => false,
    };
    let mut unread: Vec<String> = keys
        .iter()
        .filter(|(key, value)| !read(key, value))
        .map(|(key, _)| format!("`:{key}`"))
        .collect();
    unread.sort();
    unread.dedup();
    (!unread.is_empty()).then_some(Error::Unread(unread))
}

/// What is refused of the attributes of `core`, a rule about syntax: it
/// fires on nothing, and nothing reads an attribute but its `:name`, what the
/// names of its templates mean (`:names`) and a `:description` that is text
/// ([`unread`]).
#[cfg(feature = "repository")]
pub(crate) fn unread_by_syntax(core: &Core) -> Option<Error> {
    match core.key("on") {
        Some(on) => Some(Error::Untriggerable(on.to_string())),
        None => {
            let keys = core.keys.iter().filter(|(key, _)| key != "names");
            unread(&keys.cloned().collect::<Vec<_>>(), true)
        }
    }
}

/// The layer a deduction concludes `fact` in (#1848): the one its `:in`
/// names, and the primary where it says none, so one naming `:memory` is
/// the rule that says none. Into a channel it is refused,
/// [`Error::Concluded`], since a channel fact lasts one invocation and a
/// deduction holds while its premises hold.
fn conclusion_layer(fact: &mut Fact, member: &Member, kind: Kind) -> Result<(), Refusal> {
    if kind != Kind::Deduce {
        return Ok(());
    }
    if is_channel(&fact.layer) {
        return Err((
            member.written(&[]),
            Error::Concluded(member.form.to_string()),
        ));
    }
    if fact.layer.as_label() == Some(crate::primitive::MEMORY) {
        fact.layer = Syntax::Blank;
    }
    Ok(())
}

/// Where a fact in any layer stands ([`AnyLayer`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Stands {
    /// Among what must hold.
    Holds,
    /// Under `unless`.
    Unless,
    /// In a `retract`.
    Retracted,
}

/// Gives each fact written `:in _` the layer it reads in, any: the one `:in
/// ?layer` reads in where nothing else names `?layer`.
///
/// - A read of every value is in the blank layer, which answers what any layer
///   holds, each value once. The two spellings are so one rule.
/// - A read of one value is in a variable, which answers each layer's. In the
///   blank layer it would elect one among them: rules stored by 0.5 and by
///   builds before 0.6 hold that read, and go on answering so, but no author's
///   `:in _` is one. A `_` is given a name of the notation's own, `layer[1]`
///   ([`crate::syntax::unwritten`]), and each fact its own.
/// - So is a retract by pattern, which takes a value back where it is.
/// - Under `unless`, where nothing is bound, whether any layer holds a value
///   is asked of the blank layer. Which value one holds there cannot be: that
///   is refused, and a rule concludes it.
///
/// A primitive fact written in the layer `_` is left as it is, since it is the
/// form a stored rule is shown in.
pub(crate) struct AnyLayer {
    /// Each variable the form names, as often as it names it.
    named: Vec<String>,
    given: usize,
}

impl AnyLayer {
    /// That of the form whose parts are `parts`.
    pub(crate) fn of<'a>(parts: impl IntoIterator<Item = &'a Syntax>) -> AnyLayer {
        let mut named = Vec::new();
        for part in parts {
            part.variables(&mut named);
        }
        AnyLayer { named, given: 0 }
    }

    fn of_core(core: &Core) -> AnyLayer {
        let facts = (core.when.iter())
            .chain(core.unless.iter().flatten())
            .chain(&core.assert)
            .chain(&core.retract);
        let facts = facts.map(|member| &member.form);
        Self::of(facts.chain(core.keys.iter().map(|(_, value)| value)))
    }

    /// Whether `form`, a fact written by its relation's name, is in any layer.
    fn is_any(&self, form: &Syntax) -> bool {
        match super::applied_layer(form) {
            Some(Syntax::Blank) => true,
            Some(Syntax::Variable(name)) => {
                self.named.iter().filter(|other| *other == name).count() == 1
            }
            _ => false,
        }
    }

    /// Put `fact`, which `member` writes, in the layer it is in where that is
    /// any.
    pub(crate) fn name(
        &mut self,
        fact: &mut Fact,
        member: &Member,
        stands: Stands,
    ) -> Result<(), Refusal> {
        if !self.is_any(&member.form) || fact.layer == keyword(crate::primitive::MEMORY) {
            return Ok(());
        }
        if stands != Stands::Retracted && fact.selector == Selector::Many {
            fact.layer = Syntax::Blank;
        } else if stands == Stands::Unless {
            let asked = fact_parts(&member.form).map(|(_, _, value)| value);
            // `(option _)` is refused as what an `unless` never holds.
            if asked.is_some_and(|is| is != Syntax::Blank && option(&is).is_none()) {
                return Err((
                    member.written(&[]),
                    Error::Unsupported(format!(
                        "{} asks under `unless` which value some layer holds, of a relation that \
                         holds one in each: conclude the value by a rule, `(rule (deduce (?t \
                         :app/held* ?x)) (?t … ?x :in _))`, and write `(?t :app/held* …)` under \
                         `unless`, or name the layer, `:in :session`",
                        member.form
                    )),
                ));
            }
            fact.layer = Syntax::Blank;
        } else if fact.layer == Syntax::Blank {
            self.given += 1;
            fact.layer = Syntax::Variable(format!("layer[{}]", self.given));
        }
        Ok(())
    }

    /// `form`, a premise, where it is in any layer and is read otherwise than
    /// most.
    ///
    /// - A read of a view is in `:memory`, which holds all that a view
    ///   concludes.
    /// - A read of what may be missing, `(option ?x)`, is in `_`: no name an
    ///   author gives its layer is read anywhere.
    pub(crate) fn placed(&self, form: &Syntax, relations: &Relations) -> Option<Syntax> {
        let (_, relation, value) = fact_parts(form).filter(|_| self.is_any(form))?;
        let views = (relations.claims(relation.as_label()?).iter())
            .any(|claim| relations.viewed(&claim.the).is_some());
        let layer = match views {
            true => keyword(crate::primitive::MEMORY),
            false => option(&value).map(|_| Syntax::Blank)?,
        };
        let mut form = form.clone();
        *form.operand_mut()?.items.last_mut()? = layer;
        Some(form)
    }

    /// `core` with each of its premises [`placed`](Self::placed); `None` where
    /// that changes none.
    fn placed_in(&self, core: &Core, relations: &Relations) -> Option<Core> {
        let mut changed = false;
        let mut core = core.clone();
        for member in (core.when.iter_mut()).chain(core.unless.iter_mut().flatten()) {
            if let Some(form) = self.placed(&member.form, relations) {
                member.form = form;
                changed = true;
            }
        }
        changed.then_some(core)
    }
}

/// A fact a rule writes, with the claim it is held to and the value it
/// gives as that claim's relation is written, `{key value}` of an entry.
struct ClaimedWrite<'a> {
    member: &'a Member,
    value: Syntax,
    claim: &'a Claim,
}

/// Each of `members` written in a relation's own name, with the claim it
/// fits, where it fits one.
fn claimed_writes<'a>(members: &'a [Member], relations: &'a Relations) -> Vec<ClaimedWrite<'a>> {
    members
        .iter()
        .filter_map(|member| {
            let (Some(subject), relation, value) = fact_parts(&member.form)? else {
                return None;
            };
            let claim = relations
                .fitting(relation.as_label()?, subject, &value, false)
                .ok()?;
            Some(ClaimedWrite {
                member,
                value,
                claim,
            })
        })
        .collect()
}

/// The claims `fact`, a primitive one, is of, each with the value as it
/// writes it: every claim kept under its attribute, and of the collection it
/// writes an entry of, each in the order of what they say. A primitive fact
/// names no claim, so it is of each of them, and an entry is of the claims of
/// its whole attribute too, whichever way it is written. None where the
/// relation is a variable, or no claim is written for it: what a concept
/// infers says nothing of what is stored.
fn claims_of<'a>(fact: &Fact, relations: &'a Relations) -> Vec<(&'a Claim, Syntax)> {
    let kept = |attribute: &str, keyed: bool, value: Syntax| {
        let mut kept = relations.kept_under(attribute);
        if kept.iter().any(|claim| claim.concept) {
            return Vec::new();
        }
        kept.retain(|claim| matches!(claim.value, Type::Keyed { .. }) == keyed);
        // `:x` and `:x*` are one claim, and so is one relation of one type by
        // two names, or by none.
        kept.sort_by_cached_key(|claim| (claim.value.form().to_string(), claim.name.clone()));
        kept.dedup_by(|claim, first| claim.value.form() == first.value.form());
        kept.into_iter()
            .map(|claim| (claim, value.clone()))
            .collect()
    };
    let entry = |key: Syntax| Syntax::Map(vec![(key, fact.is.clone())]);
    let (attribute, collection) = match &fact.the {
        super::primitive::The::Attribute(attribute) => {
            let key = |key: &str| entry(Syntax::Constant(Value::String(key.into())));
            let collection = attribute.split_once('/');
            (
                Some(attribute.clone()),
                collection.map(|(domain, name)| (domain, key(name))),
            )
        }
        super::primitive::The::Entry { domain, key, .. } => (
            match key {
                Syntax::Constant(Value::String(name)) => Some(format!("{domain}/{name}")),
                _ => None,
            },
            Some((domain.as_str(), entry(key.clone()))),
        ),
        super::primitive::The::Variable(_) => (None, None),
    };
    let mut claims = attribute.map_or_else(Vec::new, |attribute| {
        kept(&attribute, false, fact.is.clone())
    });
    claims.extend(collection.map_or_else(Vec::new, |(domain, entry)| kept(domain, true, entry)));
    claims
}

/// Whether a premise of `premises` is written in a relation's own name. A
/// rule is stored with none, so its author wrote it.
fn names_a_relation(premises: &[Syntax]) -> bool {
    premises
        .iter()
        .any(|premise| is_fact(premise) && !matches!(Fact::read(premise), Ok(Some(_))))
}

/// The refusal of `member`, a fact asserted in the primitive form, where no
/// claim of its relation takes the value, as the same fact in the
/// relation's own name is refused: a value of another type written out, a
/// record with a member too many or too few, or a variable the premises bind
/// to another type. One claim that takes it is enough, since every claim of
/// the relation reads it.
///
/// The primitive form is what a rule is stored as, and it says less than what
/// its author wrote: a keyword and a case of a listing are both `(entity
/// ?x)`, and a concept's value has no type. A variable is refused only where
/// no value it is read as is one the claim takes ([`Mistyped::never`]), or
/// where it is read as any value ([`read_untyped`]), so that a rule that is taken is
/// taken in the form it is stored in. A rule with a premise in a relation's own
/// name is not in that form: it is refused as with the write in its own name.
///
/// [`Mistyped::never`]: crate::Mistyped::never
///
/// A fact retracted is not asked: it takes back what is stored, whatever
/// wrote it ([`Role::Retract`]). A rule a peer wrote does not come here, so
/// it runs as it did.
fn unclaimed_write(
    member: &Member,
    when: &[Premise],
    typed: &[(String, Type)],
    premises: &[Syntax],
    relations: &Relations,
) -> Option<Refusal> {
    // One that does not read is refused where it is resolved.
    let fact = Fact::read(&member.form).ok()??;
    let claims = claims_of(&fact, relations);
    let refuses: fn(&Error) -> bool = match names_a_relation(premises) {
        true => |_| true,
        false => |error| match error {
            Error::Mistyped(misfit) => misfit.never(),
            Error::Unlisted(unlisted) => unlisted.never(),
            _ => true,
        },
    };
    let form = &member.form;
    let mut refused = Vec::new();
    for (claim, value) in &claims {
        let misfit = claim
            .value
            .misfit(value)
            .map(|why| Error::Refused(format!("{form} {why}")))
            .or_else(|| written(form, &claim.name, value, claim).err())
            .map(|error| (member.written(&[]), error));
        let misfit = misfit.or_else(|| {
            let write = [ClaimedWrite {
                member,
                value: value.clone(),
                claim,
            }];
            unlisted(&write, when, premises, relations)
                .filter(|(_, error)| refuses(error))
                .or_else(|| mistyped(&write, premises, false, typed, relations, refuses))
                .or_else(|| {
                    let error = read_untyped(&write[0], premises, relations)?;
                    Some((member.written(&[]), error))
                })
        });
        refused.push(misfit?);
    }
    if refused.len() > 1 {
        let listed = claims.iter().map(|(claim, _)| claim.signature()).collect();
        return Some((
            member.written(&[]),
            Error::Unfitting(form.to_string(), listed),
        ));
    }
    refused.pop()
}

/// The refusal of `write` where a variable of it is read by a premise in the
/// primitive form as any value, `:is ?x`, of a relation that no claim types.
/// In the relation's own name such a read is narrowed to the type written
/// ([`narrowed`]), and what is stored keeps it, `(text ?x)`; the primitive
/// form is taken as it is, so its author writes the type. What a concept
/// derives is left out: it is stored with no type.
fn read_untyped(write: &ClaimedWrite, premises: &[Syntax], relations: &Relations) -> Option<Error> {
    let mut found = Vec::new();
    typed_parts(&write.value, &write.claim.value, &mut found);
    // A record is written whole by a variable too, which no type word says.
    let mut whole = Vec::new();
    kinds(&write.value, &write.claim.value, &mut whole);
    let whole: Vec<(Syntax, Type)> = whole
        .into_iter()
        .filter(|(_, kind)| matches!(kind, Type::Record(_)))
        .map(|(name, kind)| (Syntax::Variable(name), kind.clone()))
        .collect();
    found.extend(whole.iter().map(|(part, kind)| (part, kind.clone())));
    let of_any = |name: &str| {
        let mut reads = premises
            .iter()
            .filter_map(|premise| Fact::read(premise).ok().flatten())
            .filter(|fact| fact.is == Syntax::Variable(name.into()))
            .peekable();
        reads.peek().is_some()
            && reads.all(|fact| {
                let super::primitive::The::Attribute(attribute) = &fact.the else {
                    return false;
                };
                // What Dialog keeps for itself, as the ranks of an election,
                // no claim can type.
                !attribute.starts_with("dialog.")
                    && relations
                        .kept_under(attribute)
                        .iter()
                        .all(|claim| !claim.concept && claim.value == Type::Any)
            })
    };
    let types = super::view::types_checked(premises, relations, Claim::written);
    found.into_iter().find_map(|(part, declared)| {
        let Syntax::Variable(name) = option(part).unwrap_or(part) else {
            return None;
        };
        let typed = !matches!(
            types.get(name),
            None | Some(super::view::Bound::Typed(Type::Any))
        );
        if typed || !of_any(name) {
            return None;
        }
        Some(Error::Mistyped(Box::new(crate::Mistyped {
            write: write.member.form.to_string(),
            variable: format!("?{name}"),
            declared: declared.form().to_string(),
            bound: Type::Any.form().to_string(),
            folds: false,
            whole: None,
            given: Some(match declared {
                Type::Word(word) => format!(
                    "its premises read ?{name} as any value; read it as `:is ({word} ?{name})`"
                ),
                _ => format!(
                    "its premises read ?{name} as any value; read it by the name of a relation \
                     declared `{}`",
                    declared.form()
                ),
            }),
        })))
    })
}

/// Each variable of `value` with the type written on it there, `{:a (text ?a)}`.
fn types_said(value: &Syntax, found: &mut Vec<(String, Type)>) {
    let value = option(value).unwrap_or(value);
    match value {
        Syntax::Map(entries) => {
            return entries
                .iter()
                .for_each(|(_, value)| types_said(value, found));
        }
        Syntax::Tuple(items) => return items.iter().for_each(|item| types_said(item, found)),
        _ => {}
    }
    if let Some((kind, Syntax::Variable(name))) = super::stating(value) {
        found.push((name.clone(), kind));
    } else if let Some((word, Syntax::Variable(name))) = written_type(value)
        && word != "any"
        && let Ok(kind) = Type::read(&Syntax::Reference(word.into()))
    {
        found.push((name.clone(), kind));
    }
}

/// What each premise written as a primitive fact reads each variable as:
/// the type written on it, `(text ?x)`, or, where none is, the one type every
/// claim of its relation gives it.
pub(crate) fn primitive_reads(premises: &[Syntax], relations: &Relations) -> Vec<(String, Type)> {
    let mut read = Vec::new();
    for premise in premises {
        let Ok(Some(fact)) = Fact::read(premise) else {
            continue;
        };
        let mut said = Vec::new();
        types_said(&fact.is, &mut said);
        let mut claimed: Option<Vec<(String, &Type)>> = None;
        let claims = claims_of(&fact, relations);
        for (claim, value) in &claims {
            let mut found = Vec::new();
            kinds(value, claim.written(), &mut found);
            claimed = Some(match claimed {
                None => found,
                Some(held) => held.into_iter().filter(|of| found.contains(of)).collect(),
            });
        }
        for (name, kind) in claimed.unwrap_or_default() {
            match said.iter_mut().find(|(typed, _)| *typed == name) {
                None => said.push((name, kind.clone())),
                // A keyword, or a case of a listing, is read by the type it
                // is stored as, `(entity ?x)`: the claim says which it is.
                Some((_, typed))
                    if !matches!(typed, Type::Enum(_)) && typed.word() == kind.word() =>
                {
                    *typed = kind.clone();
                }
                Some(_) => {}
            }
        }
        if let Syntax::Variable(name) = &fact.of {
            said.push((name.clone(), Type::Word("entity".into())));
        }
        read.extend(said);
    }
    read
}

/// `core` with each read of a value it writes whole, into a claim of a record,
/// typed by that record where the read says less, `(?x :s/x* ({:a text} ?v))`:
/// what is stored of another type is then no match, as it is of a member
/// written by its name ([`narrowed`]). It is what an author may write, so what
/// is judged and stored of the rule is as if they had.
///
/// `None` where every write fits as it is read, or one doesn't fit so either:
/// the rule is then judged as it is written. What the writes ask of one variable
/// is asked together, so no order of them says which rule it is.
fn narrowed_records(core: &Core, relations: &Relations) -> Option<Core> {
    let mut writes = claimed_writes(&core.assert, relations);
    let primitive = claimed_primitives(core, relations).into_iter();
    writes.extend(primitive.map(|(member, value, claim)| ClaimedWrite {
        member,
        value,
        claim,
    }));
    // No member of a record is typed as a record, so a write asks one of the
    // whole of what it writes alone.
    let found: Vec<(&str, &Type)> = writes
        .iter()
        .filter_map(|write| match option(&write.value).unwrap_or(&write.value) {
            Syntax::Variable(name) if matches!(write.claim.written(), Type::Record(_)) => {
                Some((name.as_str(), write.claim.written()))
            }
            _ => None,
        })
        .collect();
    if found.is_empty() {
        return None;
    }
    let forms = |core: &Core| -> Vec<Syntax> {
        core.when.iter().map(|member| member.form.clone()).collect()
    };
    let refused = |premises: &[Syntax]| {
        let types = super::view::types_checked(premises, relations, Claim::written);
        let read = super::whole::Read::new(premises, &types, relations);
        writes.iter().any(|write| {
            let form = &write.member.form;
            unheld(
                &form.to_string(),
                &write.value,
                &write.claim.value,
                &types,
                premises,
                relations,
            )
            .is_some()
                || super::whole::misfit(form, &write.value, write.claim, false, &read).is_some()
        })
    };
    let premises = forms(core);
    if !refused(&premises) {
        return None;
    }
    // Each variable's asks are met before any read is typed.
    let mut asked: std::collections::BTreeMap<String, Type> = Default::default();
    let mut open: Vec<(String, Type)> = found
        .into_iter()
        .map(|(name, kind)| (name.to_string(), kind.clone()))
        .collect();
    while let Some((name, kind)) = open.pop() {
        for name in tied_to(&name, &premises) {
            let kind = match asked.get(name) {
                Some(beside) => super::claim::both(beside, &kind)?,
                None => kind.clone(),
            };
            if asked.get(name) == Some(&kind) {
                continue;
            }
            for premise in &premises {
                match formula_parts(premise) {
                    // A record written out: each of its members is asked.
                    Some((Syntax::Variable(whole), "=", Syntax::Map(entries)))
                    | Some((Syntax::Map(entries), "=", Syntax::Variable(whole)))
                        if whole == name =>
                    {
                        let Type::Record(members) = &kind else {
                            continue;
                        };
                        for (key, value) in entries {
                            let field = super::member(key)
                                .and_then(|name| members.iter().find(|(known, _)| known == name));
                            if let (Some((_, field)), Syntax::Variable(name)) =
                                (field, option(value).unwrap_or(value))
                                && field.kind != Type::Any
                            {
                                open.push((name.clone(), field.kind.clone()));
                            }
                        }
                    }
                    // What it gives is its source, where that is there. A
                    // fallback is not asked: a read of it typed so takes away
                    // the rows whose source is there.
                    Some((_, "coalesce", _)) => {
                        if let Some((Syntax::Variable(source), _, result)) = coalesced(premise)
                            && result == name
                        {
                            open.push((source.clone(), kind.clone()));
                        }
                    }
                    _ => {}
                }
            }
            asked.insert(name.to_string(), kind);
        }
    }
    let mut read = Vec::new();
    for premise in premises.iter().filter(|premise| is_fact(premise)) {
        premise.variables(&mut read);
    }
    // What an equality takes out with a type already is not narrowed, as a read
    // of another type than `any` is not.
    let types = super::view::types_checked(&premises, relations, Claim::written);
    read.extend(
        taken_out(&premises, &types)
            .into_iter()
            .map(|(name, _)| name),
    );
    let mut typed = core.clone();
    for member in &mut typed.when {
        // What no fact reads, an equality takes out of what one does.
        if let Some((whole, Syntax::Map(entries))) = taken_apart(&member.form)
            && !asked.contains_key(whole)
        {
            let entries = entries
                .iter()
                .map(|(key, value)| {
                    let kind = match option(value).unwrap_or(value) {
                        Syntax::Variable(name) if !read.contains(name) => asked.get(name),
                        _ => None,
                    };
                    let typed = match (kind, option(value)) {
                        (Some(kind), Some(inner)) => {
                            super::apply("option", vec![super::stated(kind, inner.clone())])
                        }
                        (Some(kind), None) => super::stated(kind, value.clone()),
                        (None, _) => value.clone(),
                    };
                    (key.clone(), typed)
                })
                .collect();
            let apart = Syntax::Map(entries);
            member.form = super::apply_parts(Syntax::Variable(whole.clone()), "=", apart);
        }
        for (name, kind) in &asked {
            if let Some(form) = typed_read(&member.form, name, kind, relations) {
                member.form = form;
            }
        }
    }
    let premises = forms(&typed);
    (typed.when != core.when && !refused(&premises)).then_some(typed)
}

/// `premise`, a fact read through a claim an author wrote, with `name` typed
/// where it is read as `any`, itself or a member of it, so that what it takes is
/// of `kind` there ([`super::claim::asked_of`]); `None` where it is not read so.
fn typed_read(premise: &Syntax, name: &str, kind: &Type, relations: &Relations) -> Option<Syntax> {
    fn read(value: &Syntax, name: &str, held: &Type, kind: &Type) -> Option<Syntax> {
        if let Some(inner) = option(value) {
            return Some(super::apply("option", vec![read(inner, name, held, kind)?]));
        }
        match value {
            Syntax::Variable(known) if known == name => {
                let typed = super::claim::asked_of(held, kind);
                (typed != *held).then(|| super::stated(&typed, value.clone()))
            }
            Syntax::Map(entries) => {
                let mut found = false;
                let entries = entries
                    .iter()
                    .map(|(key, value)| {
                        let field = match held {
                            Type::Record(members) => member(key)
                                .and_then(|name| members.iter().find(|(known, _)| known == name))
                                .map(|(_, field)| &field.kind),
                            Type::Any => Some(held),
                            _ => None,
                        };
                        let typed = field.and_then(|held| read(value, name, held, kind));
                        found |= typed.is_some();
                        (key.clone(), typed.unwrap_or_else(|| value.clone()))
                    })
                    .collect();
                found.then_some(Syntax::Map(entries))
            }
            _ => None,
        }
    }
    let (_, _, value) = fact_parts(premise)?;
    let claim = claim_of(premise, relations).filter(|claim| !claim.concept)?;
    let typed = read(&value, name, claim.written(), kind)?;
    replaced(premise, &value, &typed)
}

/// `premise`, a fact, with `typed` where it reads `value`.
fn replaced(premise: &Syntax, value: &Syntax, typed: &Syntax) -> Option<Syntax> {
    let Syntax::Application(operator, operand) = premise else {
        return None;
    };
    let mut operand = operand.clone();
    let read = operand.items.get_mut(1).filter(|read| *read == value)?;
    *read = typed.clone();
    Some(Syntax::Application(operator.clone(), operand))
}

/// The first write of `asserted` (or retracted) whose value, or a
/// collection's key, is a variable the premises `when` bind to what the
/// type the write's claim gives it holds none of, `(?m :message/t ?n)`
/// with `t` text and `?n` read `(?m :message/n ?n)`, an integer: the rule
/// would conclude nothing, or a value of another kind than its claim's,
/// so it is refused at the check. A variable is typed as a handler's
/// send is, by every premise that binds it ([`super::view::bound_types`]):
/// a fact's claim, an election or a fold, an `=` to a value, a list or a
/// record written out, and a formula by what the engine makes of its
/// inputs, `math-difference` of two naturals an integer. A number is
/// typed by its kind and its size ([`super::claim::number_holds`]): an
/// integer concluded into a natural, a float into an integer, a natural
/// into a float, or an unsized value into a sized field, is refused, but
/// one that a premise reads as the field's type too goes into it. A type
/// that is `any`, or not known, refuses nothing.
fn mistyped(
    asserted: &[ClaimedWrite],
    premises: &[Syntax],
    retracted: bool,
    typed: &[(String, Type)],
    relations: &Relations,
    refuses: fn(&Error) -> bool,
) -> Option<Refusal> {
    let types = super::view::types_checked(premises, relations, Claim::written);
    let read = super::whole::Read::new(premises, &types, relations);
    for ClaimedWrite {
        member,
        value,
        claim,
    } in asserted
    {
        let write = member.form.to_string();
        let whole = || super::whole::misfit(&member.form, value, claim, retracted, &read);
        let refused = unheld(&write, value, &claim.value, &types, premises, relations)
            .filter(refuses)
            .or_else(|| whole().map(|misfit| Error::Mistyped(Box::new(misfit))))
            .filter(refuses);
        if let Some(error) = refused {
            return Some((member.written(&[]), error));
        }
        if let Some(error) = mispicked(&write, value, claim, &types).filter(refuses) {
            return Some((member.written(&[]), error));
        }
        if let Some(error) = misgathered(&write, value, claim).filter(refuses) {
            return Some((member.written(&[]), error));
        }
        let mut found = Vec::new();
        typed_parts(value, &claim.value, &mut found);
        for (written, declared) in found {
            let Syntax::Variable(name) = option(written).unwrap_or(written) else {
                continue;
            };
            let tied = tied_to(name, premises);
            let by_case = typed.iter().any(|(read, kind)| {
                tied.contains(read.as_str())
                    && matches!((kind, &declared), (Type::Enum(cases), Type::Enum(listing))
                        if cases.iter().all(|case| listing.contains(case)))
            });
            if !by_case
                && let Some(error) =
                    unsaid(&write, name, &declared, &types, premises, relations).filter(refuses)
            {
                return Some((member.written(&[]), error));
            }
            let unfit = super::view::unfit_concluded;
            let Some(unfit) = types.get(name).and_then(|bound| unfit(&declared, bound)) else {
                continue;
            };
            let error = Error::Mistyped(Box::new(crate::Mistyped {
                write: member.form.to_string(),
                variable: format!("?{name}"),
                declared: declared.form().to_string(),
                bound: unfit,
                folds: false,
                whole: None,
                given: None,
            }));
            if refuses(&error) {
                return Some((member.written(&[]), error));
            }
        }
    }
    None
}

/// The refusal of `write`, whose value picks one of several, `(max ?v)` or
/// `(max {:key ?k :value ?v} :by ?v)`, where `types` binds a variable of it to
/// what its claim holds none of: whichever is picked is dropped, so the rule
/// would conclude nothing (#2460). A number of another type is refused as the
/// rule with no pick refuses it: the claim reads what is picked as its own
/// type, 2.9 as the `integer` 2, so the rule would conclude another number
/// (#2758).
///
/// The type is asked of the one picked ([`picking`]), so a value that may fit,
/// one read as `any` or one of the cases of a listing, is concluded where it
/// does.
fn mispicked(
    write: &str,
    value: &Syntax,
    claim: &Claim,
    types: &std::collections::BTreeMap<String, super::view::Bound>,
) -> Option<Error> {
    let mut found = Vec::new();
    typed_parts(crate::primitive::picked(value)?, &claim.value, &mut found);
    found.into_iter().find_map(|(written, declared)| {
        let Syntax::Variable(name) = option(written).unwrap_or(written) else {
            return None;
        };
        let bound = super::view::unfit(&declared, types.get(name)?)?;
        let declared = declared.form().to_string();
        let misfit = crate::Mistyped {
            write: write.to_string(),
            variable: format!("?{name}"),
            declared,
            bound,
            folds: false,
            whole: None,
            given: None,
        };
        misfit.never().then(|| Error::Mistyped(Box::new(misfit)))
    })
}

/// The refusal of `write`, whose value counts or gathers a set, `(count ?v)` or
/// `(distinct ?v)`, where its claim takes no number or no set: every one is
/// dropped, so the rule would conclude nothing.
fn misgathered(write: &str, value: &Syntax, claim: &Claim) -> Option<Error> {
    let mut gathered = gathered(value, claim).into_iter();
    gathered.find_map(|(written, word, declared)| {
        let (bound, given) = match word {
            "count" => (
                "natural",
                "a count is a `natural`; declare the concept `natural`",
            ),
            "distinct" => ("a set", "it is a set; declare the concept `any`"),
            _ => return None,
        };
        let holds = match &declared {
            Type::Word(kind) => word == "count" && super::claim::number(kind),
            _ => false,
        };
        let misfit = || crate::Mistyped {
            write: write.to_string(),
            variable: written.to_string(),
            declared: declared.form().to_string(),
            bound: bound.to_string(),
            folds: false,
            whole: None,
            given: Some(given.to_string()),
        };
        (!holds).then(|| Error::Mistyped(Box::new(misfit())))
    })
}

/// What `value` gathers, `(count ?v)`, with the word that says how and the type
/// `claim` gives it.
fn gathered<'a>(value: &'a Syntax, claim: &'a Claim) -> Vec<(&'a Syntax, &'static str, Type)> {
    let mut found = Vec::new();
    typed_parts(value, &claim.value, &mut found);
    let each = found.into_iter().filter_map(|(written, declared)| {
        let gather = crate::view::shape::spread::Gather::written(written)?;
        let word = crate::view::shape::spread::Gather::of(&gather)?.word();
        Some((written, word, declared))
    });
    each.collect()
}

/// The claim the fact `premise` fits, where it fits one.
pub(crate) fn claim_of<'a>(
    premise: &Syntax,
    relations: &'a Relations,
) -> Option<&'a super::claim::Claim> {
    let (Some(subject), relation, value) = fact_parts(premise)? else {
        return None;
    };
    relations
        .fitting(relation.as_label()?, subject, &value, false)
        .ok()
}

/// What to say of each write of `core`, or send of its head's handlers, of a
/// value that the definitions known here of the concepts it is read
/// through bind to a type no value of which is of the type written as it
/// is: the rule is taken, as a definition that arrives later may bind
/// another. From the ones known it concludes nothing, or, of a number, that
/// number read as one of the type written. Of a claim that lists its cases,
/// each case known that it does not list is said, as it is not concluded.
fn unmet(core: &Core, relations: &Relations) -> Vec<String> {
    let said: std::collections::BTreeSet<String> = each_unmet(core, relations)
        .into_iter()
        .map(|unmet| unmet.message)
        .collect();
    said.into_iter().collect()
}

/// What [`unmet`] says of each write no definition known fits, by the write
/// and the variable it is of. A write that only leaves cases out concludes the
/// others, and is not among them.
pub(crate) fn unmet_writes(
    core: &Core,
    relations: &Relations,
) -> std::collections::BTreeMap<(String, String), String> {
    let each = each_unmet(core, relations).into_iter();
    each.filter(|unmet| unmet.nothing)
        .map(|unmet| (unmet.of, unmet.message))
        .collect()
}

/// What is to be said of one write ([`unmet`]).
struct Unmet {
    /// The write, and the variable it is of.
    of: (String, String),
    message: String,
    /// Whether no definition known fits it, and not only some case of one.
    nothing: bool,
}

/// What [`unmet`] says, each apart.
fn each_unmet(core: &Core, relations: &Relations) -> Vec<Unmet> {
    let premises: Vec<Syntax> = core.when.iter().map(|member| member.form.clone()).collect();
    let concepts: std::collections::BTreeSet<String> = premises
        .iter()
        .filter_map(|premise| Some(fact_parts(premise)?.1.as_label()?.to_string()))
        .filter(|name| relations.claims(name).iter().any(|claim| claim.concept))
        .map(|name| format!("`:{name}`"))
        .collect();
    let asked = written_types(core, &[], relations).asked;
    let mut said = Vec::new();
    if concepts.is_empty() || asked.is_empty() {
        return said;
    }
    let concepts = concepts.into_iter().collect::<Vec<_>>().join(" and ");
    let types = super::view::types_checked(&premises, relations, Claim::reads);
    for (name, writes) in asked {
        for (kind, write) in writes {
            let Some(bound) = types
                .get(&name)
                .and_then(|bound| super::view::unfit(&kind, bound))
            else {
                continue;
            };
            let misfit = crate::Mistyped {
                write,
                variable: format!("?{name}"),
                declared: kind.form().to_string(),
                bound,
                folds: false,
                whole: None,
                given: None,
            };
            if misfit.never() {
                said.push(Unmet {
                    of: (misfit.write.clone(), misfit.variable.clone()),
                    message: misfit.unmet(&concepts),
                    nothing: true,
                });
                continue;
            }
            // What the read leaves out ([`guarded`]).
            if let (Type::Enum(listing), Some(super::view::Bound::Typed(Type::Enum(cases)))) =
                (&kind, types.get(&name))
            {
                let left: std::collections::BTreeSet<&String> = cases
                    .iter()
                    .filter(|case| !listing.contains(case))
                    .collect();
                said.push(Unmet {
                    of: (misfit.write.clone(), misfit.variable.clone()),
                    message: misfit.left_out(&concepts, &left),
                    nothing: false,
                });
            }
        }
    }
    said
}

/// Each part of `value`, written where a value of `kind` stands, that a
/// type a word says is given, with that type: `value` itself, or a
/// record's members and a keyed collection's entries (and their keys,
/// text), each by its own type.
fn typed_parts<'a>(value: &'a Syntax, kind: &'a Type, found: &mut Vec<(&'a Syntax, Type)>) {
    let value = option(value).unwrap_or(value);
    match (value, kind) {
        (Syntax::Map(entries), Type::Record(members)) => {
            for (key, member_value) in entries {
                if let Some((_, field)) =
                    member(key).and_then(|name| members.iter().find(|(known, _)| known == name))
                {
                    typed_parts(member_value, &field.kind, found);
                }
            }
        }
        (Syntax::Map(entries), Type::Keyed { key, value: kind }) => {
            for (entry_key, entry_value) in entries {
                // A key names the attribute an entry is kept under:
                // text, of a text or a positional collection.
                if key == "text" || key == super::claim::POSITION {
                    found.push((entry_key, Type::key_read()));
                }
                typed_parts(entry_value, kind, found);
            }
        }
        // A record or a collection written whole, or a type no word says,
        // is no type a variable is read under.
        (value, kind) if kind.word().is_some() => found.push((value, kind.clone())),
        _ => {}
    }
}

/// Each type asked of a variable, with the write that asks it.
type Asks = std::collections::BTreeMap<String, Vec<(Type, String)>>;

/// What a variable is demanded to be, and by which write: each type a
/// write of `core` gives a variable it writes, a fact its head asserts,
/// retracts or concludes, or a handler the markup of a premise or of its
/// head holds sends, with the write as written.
#[derive(Default)]
struct Demands {
    /// Each variable's, those asked of what takes its value among them
    /// ([`aliased`]).
    asked: Asks,
    /// Those of `asked` that hold of the variable in every row: not one asked
    /// of it as the fallback of a `coalesce`, which a row whose source is
    /// there does not take. What is read of a value of `any` is narrowed by
    /// these alone, and a fallback is judged where it is given
    /// ([`typed_coalesce`]).
    always: Asks,
    /// Those a read or a formula binds, narrowed there where at all.
    bound: std::collections::BTreeSet<String>,
    /// Those the premises meet in.
    met: Met,
}

/// The variables more than one premise gives a value, itself or through what
/// `=` ties to them, and the head writes. Where that is a number, a read of
/// `any` reads it as it is stored, and the head's variable is typed in its
/// place ([`typed_head`]): the type a write asks sees what the premises meet
/// in, and has no say in whether they do (#1807).
#[derive(Default)]
struct Met {
    /// Each of them, and the one name of all that `=` ties to it.
    classes: std::collections::BTreeMap<String, String>,
    /// The classes a read was left as it is stored of. The head's variable is
    /// typed for these alone: any other rule is as it was.
    left: std::cell::RefCell<std::collections::BTreeSet<String>>,
}

impl Met {
    /// Whether the read of `name` is left as it is stored.
    fn leaves(&self, name: &str) -> bool {
        let class = self.classes.get(name);
        class.is_some_and(|class| {
            self.left.borrow_mut().insert(class.clone());
            true
        })
    }

    /// The type of each number a read was left as it is stored of, as a
    /// premise, `(natural ?n)`, and none left for a head to type. In a rule of
    /// several facts the type is of the body, which holds for all of them or for
    /// none.
    fn typed(&self, always: &Asks) -> Result<Vec<Premise>, Error> {
        let mut typed = Vec::new();
        for class in std::mem::take(&mut *self.left.borrow_mut()) {
            let names = self.classes.iter().filter(|(_, of)| **of == class);
            for (name, _) in names {
                if let Some(kind) = narrowing(name, always)? {
                    let (kind, of) = (Syntax::Reference(kind), Syntax::Variable(name.clone()));
                    typed.push(Premise::Type { kind, of });
                    break;
                }
            }
        }
        Ok(typed)
    }

    /// Whether a read that gives `name` was left as it is stored.
    fn left(&self, name: &str) -> bool {
        let class = self.classes.get(name);
        class.is_some_and(|class| self.left.borrow().contains(class))
    }
}

/// The types `core`'s writes demand of the variables they write
/// ([`Demands`]): what a read of a relation typed `any` is narrowed to
/// (the maintainer, 2026-12-14: "inference should narrow down any to a
/// type it will be sent to").
fn demands(core: &Core, relations: &Relations) -> Demands {
    fn handlers<'a>(tree: &'a Syntax, found: &mut Vec<&'a Syntax>) {
        match tree {
            Syntax::Map(entries) => {
                for (_, entry) in entries {
                    if is_fact(entry) && matches!(Fact::read(entry), Ok(None)) {
                        found.push(entry);
                    } else {
                        handlers(entry, found);
                    }
                }
            }
            Syntax::Tuple(items) => items.iter().for_each(|item| handlers(item, found)),
            Syntax::Application(operator, operand) => {
                handlers(operator, found);
                for part in operand.items.iter().chain(operand.terms.values()) {
                    handlers(part, found);
                }
            }
            _ => {}
        }
    }
    let mut writes: Vec<&Syntax> = Vec::new();
    for member in &core.when {
        if let Some((_, "=", right)) = formula_parts(&member.form) {
            handlers(right, &mut writes);
        }
    }
    let mut demanded = written_types(core, &writes, relations);
    demanded.always = demanded.asked.clone();
    aliased(&core.when, false, &mut demanded.always);
    aliased(&core.when, true, &mut demanded.asked);
    for member in &core.when {
        let mut bound = Vec::new();
        match formula_parts(&member.form) {
            Some((_, "=" | "<" | "<=" | ">" | ">=" | "starts-with", _)) => {}
            Some((_, _, output)) => output.variables(&mut bound),
            None => member.form.variables(&mut bound),
        }
        demanded.bound.extend(bound);
    }
    if !demanded.always.is_empty() {
        demanded.met = met(core, relations);
    }
    demanded
}

/// The variables more than one read, formula or pattern of `core` gives a
/// value, those `=` ties taken as one, and one under `unless` counted: it is
/// met with what the others give. One no head of `core` writes, a handler
/// sends it, is not among them: there is no head to type.
fn met(core: &Core, relations: &Relations) -> Met {
    let root = super::view::tied_classes(core.when.iter().map(|member| &member.form));
    let mut given: std::collections::BTreeMap<String, (usize, Vec<String>)> = Default::default();
    for member in core.when.iter().chain(core.unless.iter().flatten()) {
        let mut names = Vec::new();
        match (taken_apart(&member.form), formula_parts(&member.form)) {
            (Some((_, pattern)), _) => pattern.variables(&mut names),
            (None, Some((_, "=" | "<" | "<=" | ">" | ">=" | "starts-with", _))) => {}
            (None, Some((_, _, output))) => output.variables(&mut names),
            (None, None) => member.form.variables(&mut names),
        }
        for name in names {
            let (times, of) = given
                .entry(super::view::class_of(&root, &name))
                .or_default();
            *times += 1;
            of.push(name);
        }
    }
    let mut written: std::collections::BTreeMap<String, Vec<String>> = Default::default();
    for member in core.assert.iter().chain(&core.retract) {
        if !matches!(primitive_fact(member), Ok(None)) {
            continue;
        }
        let Some((value, kind)) = asked_of(&member.form, relations) else {
            continue;
        };
        let mut found = Vec::new();
        typed_parts(&value, &kind, &mut found);
        for (part, _) in found {
            if let Syntax::Variable(name) = option(part).unwrap_or(part) {
                let class = super::view::class_of(&root, name);
                written.entry(class).or_default().push(name.clone());
            }
        }
    }
    let classes = given
        .into_iter()
        .filter(|(_, (times, _))| *times > 1)
        .filter_map(|(class, (_, of))| {
            let heads = written.get(&class)?.iter().cloned();
            Some((class, of.into_iter().chain(heads).collect::<Vec<_>>()))
        })
        .flat_map(|(class, of)| of.into_iter().map(move |name| (name, class.clone())))
        .collect();
    Met {
        classes,
        ..Met::default()
    }
}

/// What the fact `write` writes, and the type its claim gives it. `None`
/// where no one claim is its own.
fn asked_of(write: &Syntax, relations: &Relations) -> Option<(Syntax, Type)> {
    let (subject, relation, value) = fact_parts(write)?;
    let subject = subject.cloned().unwrap_or(Syntax::Blank);
    let name = relation.as_label()?;
    let claim = relations.fitting(name, &subject, &value, false).ok()?;
    Some((value, claim.value.clone()))
}

/// `is`, what a head writes where a value of `kind` stands, each variable
/// that is a number the premises meet in ([`Met`]) typed as what the
/// writes ask of it: the reads that give it are not, so the head is what
/// keeps out a text, and sees a stored `3.5` as the integer `3`.
fn typed_head(is: &Syntax, kind: &Type, demanded: &Demands) -> Result<Syntax, Error> {
    if let Some(inner) = option(is) {
        return Ok(super::apply(
            "option",
            vec![typed_head(inner, kind, demanded)?],
        ));
    }
    Ok(match (is, kind) {
        (Syntax::Map(entries), Type::Record(members)) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| {
                    let field = member(key)
                        .and_then(|name| members.iter().find(|(known, _)| known == name))
                        .map(|(_, field)| field.kind.clone());
                    match field {
                        Some(field) => Ok((key.clone(), typed_head(value, &field, demanded)?)),
                        None => Ok((key.clone(), value.clone())),
                    }
                })
                .collect::<Result<_, Error>>()?,
        ),
        (Syntax::Map(entries), Type::Keyed { value: kind, .. }) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| Ok((key.clone(), typed_head(value, kind, demanded)?)))
                .collect::<Result<_, Error>>()?,
        ),
        (Syntax::Variable(name), kind)
            if demanded.met.left(name) && kind.word().is_some_and(super::claim::number) =>
        {
            match narrowing(name, &demanded.always)? {
                Some(word) => super::apply(&word, vec![is.clone()]),
                None => is.clone(),
            }
        }
        _ => is.clone(),
    })
}

/// What `core`'s own writes, its head's handlers and `sent`, handlers its
/// premises hold, demand of the variables they name.
fn written_types(core: &Core, sent: &[&Syntax], relations: &Relations) -> Demands {
    let mut demanded = Demands::default();
    // A view's head holds its markup, each handler in it lowered to the
    // event of a template: a variable it sends is demanded to be of the
    // type of the field of the command it fills.
    for member in core.assert.iter().chain(&core.retract) {
        sent_types(&member.form, relations, &mut demanded);
    }
    let written = core.assert.iter().chain(&core.retract);
    for write in sent
        .iter()
        .copied()
        .chain(written.map(|member| &member.form))
    {
        let Some((value, kind)) = asked_of(write, relations) else {
            continue;
        };
        demanded.ask(write, &value, &kind);
    }
    for (member, value, claim) in claimed_primitives(core, relations) {
        demanded.ask(&member.form, &value, &claim.value);
    }
    demanded
}

/// Each fact `core` asserts in the primitive form that asks what the claim of
/// its relation does, of a premise written in a relation's own name: with the
/// value as that claim writes it. Where several claims are kept, any of them
/// may take the value, so no one type is asked. A rule primitive throughout
/// is as it is stored, and stays the rule it is.
fn claimed_primitives<'a>(
    core: &'a Core,
    relations: &'a Relations,
) -> Vec<(&'a Member, Syntax, &'a Claim)> {
    let when: Vec<Syntax> = core.when.iter().map(|member| member.form.clone()).collect();
    if !names_a_relation(&when) {
        return Vec::new();
    }
    let asked = core.assert.iter().filter_map(|member| {
        let fact = Fact::read(&member.form).ok()??;
        let mut claims = claims_of(&fact, relations);
        match claims.len() {
            1 => claims.pop().map(|(claim, value)| (member, value, claim)),
            _ => None,
        }
    });
    asked.collect()
}

impl Demands {
    /// `write`, which writes `value` where a value of `kind` stands, asks
    /// each variable in it to be of the type it stands for.
    fn ask(&mut self, write: &Syntax, value: &Syntax, kind: &Type) {
        let mut found = Vec::new();
        typed_parts(value, kind, &mut found);
        for (part, kind) in found {
            if let Syntax::Variable(name) = option(part).unwrap_or(part) {
                let asked = self.asked.entry(name.clone()).or_default();
                asked.push((kind, write.to_string()));
            }
        }
    }
}

/// The cases each variable may be that `core` asserts into a claim listing
/// its cases, `#[:done :todo]`: those every such claim lists, and those asked
/// of what takes its value ([`aliased`]). What reads the variable is typed by
/// them ([`guarded`]), so a case that what it reads gains later, by a second
/// claim or definition, here or from a peer, is not concluded (#1257). They
/// come from the rule's text and its targets alone, so no order of arrival
/// changes them. What is retracted is not asked: an unlisted case stored
/// before can be retracted. Claims with no case in common ask nothing here.
fn guards(
    core: &Core,
    relations: &Relations,
) -> std::collections::BTreeMap<String, std::collections::BTreeSet<String>> {
    let mut asked = Asks::default();
    let named = core.assert.iter().filter_map(|member| {
        let (subject, relation, value) = fact_parts(&member.form)?;
        let subject = subject.cloned().unwrap_or(Syntax::Blank);
        let claim = relations.fitting(relation.as_label()?, &subject, &value, false);
        Some((member, value, claim.ok()?))
    });
    for (member, value, claim) in named.chain(claimed_primitives(core, relations)) {
        let mut found = Vec::new();
        typed_parts(&value, &claim.value, &mut found);
        for (part, kind) in found {
            if let (Syntax::Variable(name), Type::Enum(_)) = (option(part).unwrap_or(part), &kind) {
                let asks = asked.entry(name.clone()).or_default();
                asks.push((kind, member.form.to_string()));
            }
        }
    }
    aliased(&core.when, false, &mut asked);
    asked
        .into_iter()
        .filter_map(|(name, asks)| {
            let cases = asks
                .into_iter()
                .filter_map(|(kind, _)| match kind {
                    Type::Enum(cases) => Some(cases.iter().cloned().collect()),
                    _ => None,
                })
                .reduce(|one: std::collections::BTreeSet<String>, other| &one & &other)?;
            (!cases.is_empty()).then_some((name, cases))
        })
        .collect()
}

/// The cases [`guards`] finds, and what tells where each is asked.
struct Guards<'a> {
    cases: &'a std::collections::BTreeMap<String, std::collections::BTreeSet<String>>,
    /// The variables a read or a formula binds.
    bound: &'a std::collections::BTreeSet<String>,
    /// What each premise that reads a claim is a value of, by its place.
    read_as: &'a [(usize, Type)],
}

impl Guards<'_> {
    /// Types the reads of a listing `when` makes, and what an equality or a
    /// `coalesce` among it gives, and answers each variable `when` types by a
    /// listing then.
    fn typed(&self, when: &mut [Premise]) -> Vec<(String, Type)> {
        for (at, kind) in self.read_as {
            if let Some(Premise::Fact(fact)) = when.get_mut(*at) {
                fact.is = guarded(&fact.is, kind, self.cases, Guard::Listed);
            }
        }
        // No fact reads what an equality alone takes out of a value, nor what
        // a `coalesce` gives, so each is guarded where it is given.
        let unread: std::collections::BTreeMap<_, _> = self
            .cases
            .iter()
            .filter(|(name, _)| !self.bound.contains(*name))
            .map(|(name, cases)| (name.clone(), cases.clone()))
            .collect();
        for premise in when.iter_mut() {
            let Premise::Constraint { left, name, right } = premise else {
                continue;
            };
            if name == "=" {
                for side in [left, right] {
                    if matches!(side, Syntax::Map(_) | Syntax::Tuple(_)) {
                        *side = guarded(side, &Type::Any, &unread, Guard::Open);
                    }
                }
            } else if name == "coalesce"
                && let Some((_, Syntax::Variable(_), _)) =
                    coalesced(&super::apply_parts(left.clone(), name, right.clone()))
            {
                *right = guarded(right, &Type::Any, self.cases, Guard::Open);
            }
        }
        when.iter()
            .filter_map(|premise| match premise {
                Premise::Fact(fact) => Some(listings(&fact.is)),
                Premise::Constraint { left, name, right } if name == "=" => {
                    Some([listings(left), listings(right)].concat())
                }
                Premise::Type { .. } => Some(listings(&premise.form())),
                _ => None,
            })
            .flatten()
            .collect()
    }
}

/// Which reads [`guarded`] types.
#[derive(Clone, Copy, PartialEq)]
enum Guard {
    /// Those of `any`, which nothing else types.
    Open,
    /// Those of an entity, a keyword or a listing.
    Listed,
}

/// `is`, a value of `kind` as a fact reads it, with each variable `guards`
/// names typed by its cases, `(#[:done :todo] ?v)`, as its author may write it.
fn guarded(
    is: &Syntax,
    kind: &Type,
    guards: &std::collections::BTreeMap<String, std::collections::BTreeSet<String>>,
    of: Guard,
) -> Syntax {
    if guards.is_empty() || super::stating(is).is_some() {
        return is.clone();
    }
    for word in ["option", "distinct"] {
        if let Some(inner) = super::wrapped(is, word) {
            return super::apply(word, vec![guarded(inner, kind, guards, of)]);
        }
    }
    let here = match kind {
        Type::Any => of == Guard::Open,
        Type::Enum(_) | Type::Keyword => of == Guard::Listed,
        Type::Word(word) => word == "entity" && of == Guard::Listed,
        _ => false,
    };
    let term = match written_type(is) {
        Some(("entity" | "keyword", inner)) => inner,
        _ => is,
    };
    match (term, kind) {
        (Syntax::Variable(name), _) if here => match guards.get(name) {
            Some(cases) => {
                let cases = Type::Enum(cases.iter().cloned().collect());
                super::stated(&cases, term.clone())
            }
            None => is.clone(),
        },
        (Syntax::Map(entries), Type::Record(_) | Type::Any) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| {
                    let field = match kind {
                        Type::Record(members) => member(key)
                            .and_then(|name| members.iter().find(|(known, _)| known == name))
                            .map(|(_, field)| &field.kind),
                        kind => Some(kind),
                    };
                    let value = match field {
                        Some(field) => guarded(value, field, guards, of),
                        None => value.clone(),
                    };
                    (key.clone(), value)
                })
                .collect(),
        ),
        (Syntax::Tuple(items), Type::Any) => Syntax::Tuple(
            items
                .iter()
                .map(|item| guarded(item, kind, guards, of))
                .collect(),
        ),
        _ => is.clone(),
    }
}

/// Into `demanded`, what each variable is demanded to be through the
/// variables `when` equates it to, `(?w = ?v)`: a pure renaming, so a
/// read of `any` binding `?v` is narrowed to what a write of `?w` asks,
/// as if the write named `?v` itself, either way round. What a `coalesce`
/// gives is its source or its fallback, so each is asked what its result
/// is, `({:value ?u :default ?f} coalesce ?v)`, the fallback only with
/// `fallbacks`. Followed through as many as there are.
fn aliased(when: &[Member], fallbacks: bool, demanded: &mut Asks) {
    // Each variable a value is asked of, and the one that takes it.
    let mut taken: Vec<(&String, &String)> = Vec::new();
    for member in when {
        match formula_parts(&member.form) {
            Some((Syntax::Variable(a), "=", Syntax::Variable(b))) if a != b => {
                taken.extend([(a, b), (b, a)]);
            }
            Some((Syntax::Map(entries), "coalesce", Syntax::Variable(result))) => {
                taken.extend(entries.iter().filter_map(|(part, given)| match given {
                    Syntax::Variable(given)
                        if given != result
                            && (fallbacks || super::member(part) != Some("default")) =>
                    {
                        Some((given, result))
                    }
                    _ => None,
                }));
            }
            _ => {}
        }
    }
    loop {
        let mut changed = false;
        for &(to, from) in &taken {
            let Some(asked) = demanded.get(from).cloned() else {
                continue;
            };
            let into = demanded.entry(to.clone()).or_default();
            for ask in asked {
                if !into.contains(&ask) {
                    into.push(ask);
                    changed = true;
                }
            }
        }
        if !changed {
            return;
        }
    }
}

/// Into `demanded`, the type each variable a handler in the markup of
/// `head` sends is demanded to be: the field of the command it fills, as
/// the view's check finds the command (`super::view`). Markup the check
/// refuses demands nothing here; it is refused there.
fn sent_types(head: &Syntax, relations: &Relations, demanded: &mut Demands) {
    fn markups<'a>(tree: &'a Syntax, into: &mut Vec<&'a Syntax>) {
        match tree {
            Syntax::Map(entries) => {
                for (key, value) in entries {
                    match (super::member(key), value) {
                        (Some("html"), Syntax::Tuple(_)) => into.push(value),
                        _ => markups(value, into),
                    }
                }
            }
            Syntax::Tuple(items) => items.iter().for_each(|item| markups(item, into)),
            Syntax::Application(operator, operand) => {
                markups(operator, into);
                for part in operand.items.iter().chain(operand.terms.values()) {
                    markups(part, into);
                }
            }
            _ => {}
        }
    }
    let mut found = Vec::new();
    markups(head, &mut found);
    for markup in found {
        let Ok(node) = crate::view::shape(&crate::view::shape::unrepeated(markup)) else {
            continue;
        };
        for event in crate::view::events(&node) {
            let Some(command) = &event.command else {
                continue;
            };
            let given: std::collections::BTreeSet<&String> =
                event.fields.iter().map(|(label, _)| label).collect();
            let Some(fields) = relations
                .claims(command)
                .iter()
                .filter(|claim| claim.in_channel())
                .find_map(|claim| match &claim.value {
                    Type::Record(fields)
                        if fields
                            .iter()
                            .map(|(name, _)| name)
                            .collect::<std::collections::BTreeSet<_>>()
                            == given =>
                    {
                        Some(fields.clone())
                    }
                    _ => None,
                })
            else {
                continue;
            };
            for (label, input) in &event.fields {
                let crate::view::Input::Variable(name) = input else {
                    continue;
                };
                let Some((_, field)) = fields.iter().find(|(field, _)| field == label) else {
                    continue;
                };
                if field.kind.word().is_some() {
                    demanded.asked.entry(name.clone()).or_default().push((
                        field.kind.clone(),
                        format!("(:{command} {{:{label} ?{name}}})"),
                    ));
                }
            }
        }
    }
}

/// The type word a read of `any` binding `name` is narrowed to: the
/// narrowest of the types `demanded` asks of it, a natural where a
/// natural and an integer are asked. Where two writes ask types no value
/// is of both, text and a natural, or a natural and a float, it is
/// refused, [`Error::Mistyped`], naming both. A variable no write asks a
/// type of, or asks a record or a collection of, which no type word
/// says, is not narrowed.
fn narrowing(name: &str, demanded: &Asks) -> Result<Option<String>, Error> {
    let Some(asked) = demanded.get(name) else {
        return Ok(None);
    };
    let mut narrowest: Option<(&str, &str)> = None;
    for (kind, write) in asked {
        let Some(word) = kind.word() else {
            continue;
        };
        let Some((held, by)) = narrowest else {
            narrowest = Some((word, write));
            continue;
        };
        let numbers = super::claim::number(held) && super::claim::number(word);
        if held == word || (numbers && super::claim::number_holds(word, held)) {
            continue;
        }
        if numbers && super::claim::number_holds(held, word) {
            narrowest = Some((word, write));
            continue;
        }
        return Err(Error::Mistyped(Box::new(crate::Mistyped {
            write: write.clone(),
            variable: format!("?{name}"),
            declared: word.to_string(),
            bound: format!("{held}, as {by} takes it"),
            folds: false,
            whole: None,
            given: None,
        })));
    }
    Ok(narrowest.map(|(word, _)| word.to_string()))
}

/// `is`, the value a read of a relation whose value is `kind` reads,
/// with each variable read where `kind` is `any`, itself or by a pattern
/// that takes a value of `any` apart, typed as what the writes ask of it in
/// every row, `always` ([`Demands`], [`narrowing`]): the engine reads a typed
/// variable only where the value stored is of its type, so a row whose value
/// is of another type is no match. A number `met` by another premise's is not
/// typed ([`Met`]).
fn narrowed(is: &Syntax, kind: &Type, always: &Asks, met: &Met) -> Result<Syntax, Error> {
    for word in ["option", "distinct"] {
        if let Some(inner) = super::wrapped(is, word) {
            return Ok(super::apply(
                word,
                vec![narrowed(inner, kind, always, met)?],
            ));
        }
    }
    // One read as a listing, or as a record, is of less than any type
    // written asks.
    if super::stating(is).is_some() {
        return Ok(is.clone());
    }
    Ok(match (is, kind) {
        (Syntax::Variable(name), Type::Any) => match narrowing(name, always)? {
            Some(word) if !(super::claim::number(&word) && met.leaves(name)) => {
                super::apply(&word, vec![is.clone()])
            }
            _ => is.clone(),
        },
        (Syntax::Map(entries), Type::Record(members)) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| {
                    let field = member(key)
                        .and_then(|name| members.iter().find(|(known, _)| known == name))
                        .map(|(_, field)| field.kind.clone());
                    match field {
                        Some(field) => Ok((key.clone(), narrowed(value, &field, always, met)?)),
                        None => Ok((key.clone(), value.clone())),
                    }
                })
                .collect::<Result<_, Error>>()?,
        ),
        // What is held as `any` says nothing of its parts, so each is read
        // as `any` too, however deep the pattern is.
        (Syntax::Map(entries), Type::Any) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| Ok((key.clone(), narrowed(value, kind, always, met)?)))
                .collect::<Result<_, Error>>()?,
        ),
        (Syntax::Tuple(items), Type::Any) => Syntax::Tuple(
            items
                .iter()
                .map(|item| narrowed(item, kind, always, met))
                .collect::<Result<_, Error>>()?,
        ),
        (form, Type::Any) if form.applies() == Some(QUASIQUOTE) => narrowed_form(form, always)?,
        _ => is.clone(),
    })
}

/// [`narrowed`] of a form after a backtick, or of a part of one: a type is
/// said of a variable there as [`TYPED`], since `(text ?x)` is a form.
fn narrowed_form(form: &Syntax, always: &Asks) -> Result<Syntax, Error> {
    let part = |part: &Syntax| narrowed_form(part, always);
    Ok(match form {
        Syntax::Variable(name) => match narrowing(name, always)? {
            Some(word) => super::apply(TYPED, vec![super::apply(&word, vec![form.clone()])]),
            None => form.clone(),
        },
        // What a run takes is a list or a map, whatever is in it.
        run if matches!(crate::pattern::rest_of(run), Some(Syntax::Variable(_))) => run.clone(),
        quoted if quoted.applies() == Some(QUOTE) => quoted.clone(),
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(part(operator)?),
            crate::syntax::Parameters {
                items: operand.items.iter().map(part).collect::<Result<_, _>>()?,
                terms: (operand.terms.iter())
                    .map(|(label, term)| Ok((label.clone(), part(term)?)))
                    .collect::<Result<_, Error>>()?,
            },
        ),
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(part).collect::<Result<_, _>>()?),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| {
                    let dots =
                        matches!(key, Syntax::Reference(dots) if dots == crate::pattern::REST);
                    let kept = dots || super::option(value).is_some();
                    let value = if kept { value.clone() } else { part(value)? };
                    Ok((key.clone(), value))
                })
                .collect::<Result<_, Error>>()?,
        ),
        other => other.clone(),
    })
}

/// The variable an equality takes apart, and the pattern it is taken apart
/// by, `(?w = {:a ?a})`, whichever is written first.
fn taken_apart(premise: &Syntax) -> Option<(&String, &Syntax)> {
    match formula_parts(premise)? {
        (Syntax::Variable(whole), "=", pattern) | (pattern, "=", Syntax::Variable(whole))
            if super::is_composite(pattern) =>
        {
            Some((whole, pattern))
        }
        _ => None,
    }
}

/// Each variable an equality among `premises` takes out of a record, with the
/// type its member has in what `types` says of the record, or of what `=` ties
/// the record to, and the one a pattern keeps what is left in
/// ([`super::whole::rest_of`]). A member of `any` is of no type said, so it is
/// left out. What one equality takes out another may take apart, each type
/// once, so a chain of them is followed to its end here.
pub(crate) fn taken_out(
    premises: &[Syntax],
    types: &std::collections::BTreeMap<String, super::view::Bound>,
) -> Vec<(String, Type)> {
    use super::view::Bound;
    let apart: Vec<_> = premises.iter().filter_map(taken_apart).collect();
    if apart.is_empty() {
        return Vec::new();
    }
    let mut types = types.clone();
    super::view::meet_ties(premises, &mut types);
    let root = super::view::tied_classes(premises);
    let mut patterns: std::collections::BTreeMap<String, Vec<&Syntax>> = Default::default();
    let mut open: Vec<(String, Type)> = Vec::new();
    for (whole, pattern) in apart {
        let class = super::view::class_of(&root, whole);
        let held: Vec<&Type> = match types.get(whole) {
            Some(Bound::Typed(kind)) => vec![kind],
            Some(Bound::All(several)) => several.iter().collect(),
            Some(Bound::Tied(each)) => each
                .iter()
                .filter_map(|bound| match bound {
                    Bound::Typed(kind) => Some(kind),
                    _ => None,
                })
                .collect(),
            _ => Vec::new(),
        };
        open.extend(held.into_iter().map(|kind| (class.clone(), kind.clone())));
        patterns.entry(class).or_default().push(pattern);
    }
    let mut asked: std::collections::BTreeMap<String, Vec<Type>> = Default::default();
    // A type written on what a pattern takes out is that variable's, whatever
    // is said of the record.
    let mut found = Vec::new();
    for pattern in patterns.values().flatten() {
        types_said(pattern, &mut found);
    }
    while let Some((class, kind)) = open.pop() {
        let Some(patterns) = patterns.get(&class) else {
            continue;
        };
        let asked = asked.entry(class).or_default();
        if asked.contains(&kind) {
            continue;
        }
        for pattern in patterns {
            let mut members = Vec::new();
            kinds(pattern, &kind, &mut members);
            let taken = members
                .into_iter()
                .filter(|(_, kind)| **kind != Type::Any)
                .map(|(name, kind)| (name, kind.clone()))
                .chain(super::whole::rest_of(pattern, &kind));
            for (name, kind) in taken {
                open.push((super::view::class_of(&root, &name), kind.clone()));
                found.push((name, kind));
            }
        }
        asked.push(kind);
    }
    found
}

/// `premise`, an equality that takes a value apart ([`taken_apart`]), with
/// each variable it alone binds typed as a read of that value by the
/// pattern would be ([`narrowed`]): the value is of what `types` says of
/// it, and of `any` where that says nothing. `None` where that is as it is
/// written.
fn narrowed_equality(
    premise: &Syntax,
    demanded: &Demands,
    types: &std::collections::BTreeMap<String, super::view::Bound>,
) -> Result<Option<Syntax>, Error> {
    let Some((whole, pattern)) = taken_apart(premise) else {
        return Ok(None);
    };
    let open: Asks = demanded
        .always
        .iter()
        .filter(|(name, _)| !demanded.bound.contains(*name))
        .map(|(name, asked)| (name.clone(), asked.clone()))
        .collect();
    let held = match types.get(whole) {
        Some(super::view::Bound::Typed(kind)) => kind,
        _ => &Type::Any,
    };
    let typed = narrowed(pattern, held, &open, &demanded.met)?;
    if typed == *pattern {
        return Ok(None);
    }
    let whole = Syntax::Variable(whole.clone());
    Ok(Some(match premise {
        Syntax::Application(left, _) if **left == whole => super::apply_parts(whole, "=", typed),
        _ => super::apply_parts(typed, "=", whole),
    }))
}

/// Whether nothing says of what type the values of `variable` are: neither
/// `known`, nor `taken`, what the equalities of `when` take out of a claimed
/// record. What a `coalesce` gives is of no type said where its source or its
/// fallback is. `seen` are the variables asked of so far.
fn of_no_type(
    variable: &str,
    when: &[Syntax],
    known: &std::collections::BTreeMap<String, super::view::Bound>,
    taken: &[(String, Type)],
    seen: &mut std::collections::BTreeSet<String>,
) -> bool {
    use super::view::Bound;
    if !seen.insert(variable.to_string()) {
        return false;
    }
    let tied = tied_to(variable, when);
    let mut given = when
        .iter()
        .filter_map(coalesced)
        .filter(|(_, _, result)| tied.contains(result))
        .peekable();
    if given.peek().is_some() {
        return given
            .flat_map(|(source, fallback, _)| [source, fallback])
            .any(|part| match part {
                Syntax::Variable(part) => of_no_type(part, when, known, taken, seen),
                _ => false,
            });
    }
    match known.get(variable) {
        None => !taken.iter().any(|(name, _)| tied.contains(name.as_str())),
        Some(Bound::Typed(Type::Any) | Bound::Number) => true,
        Some(_) => false,
    }
}

/// `premise`, a `coalesce` of `:when`, with what it gives typed as what the
/// writes ask of it, `(text ?t)`, where its fallback may be of another type:
/// a row it gives such a value is no match. The fallback itself is not
/// narrowed where it is read, as that takes away the rows whose source is
/// there. A fallback that `types`, and what the equalities among `when` take
/// out, say is of a type is held to the write by [`unheld`], so nothing is
/// said of what it gives.
fn typed_coalesce(
    premise: Premise,
    when: &[Syntax],
    demanded: &Demands,
    types: &std::collections::BTreeMap<String, super::view::Bound>,
) -> Result<Premise, Error> {
    let Premise::Constraint { left, name, right } = premise else {
        return Ok(premise);
    };
    let form = super::apply_parts(left.clone(), &name, right.clone());
    let asked = match coalesced(&form) {
        Some((_, Syntax::Variable(fallback), result)) => {
            let mut known = types.clone();
            super::view::meet_ties(when, &mut known);
            let taken = taken_out(when, types);
            let open = of_no_type(fallback, when, &known, &taken, &mut Default::default());
            match narrowing(result, &demanded.always)? {
                Some(word) if open => {
                    // One asked to be of two types no value is of both is
                    // never given.
                    narrowing(fallback, &demanded.asked)?;
                    Some(word)
                }
                _ => None,
            }
        }
        _ => None,
    };
    let right = match asked {
        Some(word) => super::apply(&word, vec![right]),
        None => right,
    };
    Ok(Premise::Constraint { left, name, right })
}

/// [`premise`], with each read of a relation typed `any`, and each value of
/// `any` an equality takes apart, narrowed to the type the writes of its
/// definition ask of what it binds ([`narrowed`]). With the type its claim
/// gives the value, where a write asks a type.
fn narrowed_premise(
    member: &Member,
    relations: &Relations,
    demanded: &Demands,
    types: &std::collections::BTreeMap<String, super::view::Bound>,
) -> Result<(Premise, Option<Use>, Option<Type>), Refusal> {
    let unread = |(premise, used)| (premise, used, None);
    if let Some(form) = narrowed_equality(&member.form, demanded, types)
        .map_err(|error| (member.written(&[]), error))?
    {
        let member = Member {
            form,
            ..member.clone()
        };
        return premise(&member, relations).map(unread);
    }
    if demanded.asked.is_empty() || primitive_fact(member)?.is_some() || !is_fact(&member.form) {
        return premise(member, relations).map(unread);
    }
    let (mut fact, used, claim) = resolved(member, relations, Role::Read)?;
    placed(&fact, member)?;
    let kind = match &claim.value {
        Type::Keyed { value, .. } => value.as_ref(),
        kind => kind,
    };
    fact.is = narrowed(&fact.is, kind, &demanded.always, &demanded.met)
        .map_err(|error| (member.written(&[]), error))?;
    let read = kind.clone();
    Ok((Premise::Fact(Box::new(fact)), Some(used), Some(read)))
}

/// Each variable `value`, a fact's as read, types by a listing, itself or
/// as a member of its record, `(#[:done :todo] ?v)`, with the listing.
fn listings(value: &Syntax) -> Vec<(String, Type)> {
    let value = option(value).unwrap_or(value);
    if let Some((cases, Syntax::Variable(name))) = listing(value) {
        let cases = super::claim::Cases::ranked(cases.into_iter().map(str::to_string));
        return vec![(name.clone(), Type::Enum(cases))];
    }
    match value {
        Syntax::Map(entries) => entries
            .iter()
            .flat_map(|(_, member_value)| listings(member_value))
            .collect(),
        Syntax::Tuple(items) => items.iter().flat_map(listings).collect(),
        _ => Vec::new(),
    }
}

/// Each variable a value of `kind` holds in `value`, with that kind.
fn kinds<'a>(value: &'a Syntax, kind: &'a Type, found: &mut Vec<(String, &'a Type)>) {
    let value = option(value).unwrap_or(value);
    let value = written_type(value).map_or(value, |(_, inner)| inner);
    match (value, kind) {
        (Syntax::Variable(name), kind) => found.push((name.clone(), kind)),
        (Syntax::Map(entries), Type::Record(members)) => {
            for (key, member_value) in entries {
                if let Some((_, field)) =
                    member(key).and_then(|name| members.iter().find(|(known, _)| known == name))
                {
                    kinds(member_value, &field.kind, found);
                }
            }
        }
        // A member of a value of no type said is of none either.
        (Syntax::Map(entries), Type::Any) => {
            for (_, member_value) in entries {
                kinds(member_value, kind, found);
            }
        }
        _ => {}
    }
}

/// `variable` and every variable an equality among `premises` ties it to,
/// directly or through others.
pub(crate) fn tied_to<'a>(
    variable: &'a str,
    premises: &'a [Syntax],
) -> std::collections::BTreeSet<&'a str> {
    let mut tied = std::collections::BTreeSet::from([variable]);
    loop {
        let before = tied.len();
        for premise in premises {
            if let Some((Syntax::Variable(left), "=", Syntax::Variable(right))) =
                formula_parts(premise)
                && (tied.contains(left.as_str()) || tied.contains(right.as_str()))
            {
                tied.extend([left.as_str(), right.as_str()]);
            }
        }
        if tied.len() == before {
            break;
        }
    }
    tied
}

/// The constants the text of `premises` gives `variable`, each once and in
/// the order of its text, whatever order the premises are in: those an
/// equality ties it to, directly or through other variables, and those a
/// `coalesce` gives it as its source or its fallback.
fn constants_given<'a>(variable: &'a str, premises: &'a [Syntax]) -> Vec<&'a Syntax> {
    let mut found = std::collections::BTreeMap::new();
    let mut asked = std::collections::BTreeSet::new();
    let mut open = vec![variable];
    while let Some(name) = open.pop() {
        if asked.contains(name) {
            continue;
        }
        let tied = tied_to(name, premises);
        let is_tied =
            |term: &Syntax| matches!(term, Syntax::Variable(name) if tied.contains(name.as_str()));
        let (mut constants, mut given) = (Vec::new(), Vec::new());
        for premise in premises {
            match formula_parts(premise) {
                Some((left, "=", right)) => {
                    for (one, other) in [(left, right), (right, left)] {
                        if is_tied(one) && matches!(other, Syntax::Constant(_)) {
                            constants.push(other);
                        }
                    }
                }
                Some((Syntax::Map(entries), "coalesce", result)) if is_tied(result) => {
                    given.extend(entries.iter().map(|(_, value)| value));
                }
                _ => {}
            }
        }
        asked.extend(tied);
        for value in given {
            match value {
                Syntax::Variable(name) => open.push(name),
                Syntax::Constant(_) => constants.push(value),
                // Not a term a `coalesce` takes: refused as that, or for
                // what it is, where the premise is read.
                _ => {}
            }
        }
        found.extend(
            constants
                .into_iter()
                .map(|value| (value.to_string(), value)),
        );
    }
    found.into_values().collect()
}

/// The refusal of `write`, a fact a rule with `premises` writes or retracts,
/// where the rule's own text gives the entry it names a key the collection
/// cannot hold, in place or as [`constants_given`] says: a match with that
/// key would be set aside as the rule fires. The refusal is the one a write
/// of that entry with no premise meets. A key the data gives is judged as
/// the rule fires, and a match with a wrong one is set aside and reported
/// (`dialog.rule/set-aside`). A deduction stores no entry, so its head is
/// not asked this.
fn unusable_key(write: &Member, premises: &[Syntax], relations: &Relations) -> Option<Error> {
    let (Some(subject), relation, value) = fact_parts(&write.form)? else {
        return None;
    };
    let claim = relations
        .fitting(relation.as_label()?, subject, &value, false)
        .ok()?;
    let (Type::Keyed { .. }, Syntax::Map(entries)) = (&claim.value, &value) else {
        return None;
    };
    let [(key, _)] = entries.as_slice() else {
        return None;
    };
    let keys = match key {
        Syntax::Variable(name) => constants_given(name, premises),
        // No key at all, which the write itself is refused for.
        Syntax::Blank => return None,
        key => vec![key],
    };
    keys.into_iter()
        .find_map(|key| match claim.value.positional() {
            true => super::compile::position(key)
                .is_none()
                .then(|| Error::Unpositioned(write.form.to_string(), key.to_string())),
            false => match super::compile::key_name(key) {
                Ok(name) => {
                    crate::compile::entry(&claim.the, dialog_query::Keyed::Dictionary, &name?).err()
                }
                Err(error) => Some(error),
            },
        })
}

/// The constant an equality among `premises` gives `variable`, directly or
/// through a variable tied to it.
pub(crate) fn constant_tied_to<'a>(variable: &str, premises: &'a [Syntax]) -> Option<&'a Syntax> {
    let tied = tied_to(variable, premises);
    premises.iter().find_map(|premise| {
        let (left, "=", right) = formula_parts(premise)? else {
            return None;
        };
        [(left, right), (right, left)]
            .into_iter()
            .find_map(|(one, other)| match (one, other) {
                (Syntax::Variable(name), Syntax::Constant(_)) if tied.contains(name.as_str()) => {
                    Some(other)
                }
                _ => None,
            })
    })
}

/// Whether an equality among `premises` gives `variable`, or one tied to
/// it, a case of `listing`.
pub(crate) fn given_a_case(variable: &str, listing: &[String], premises: &[Syntax]) -> bool {
    let tied = tied_to(variable, premises);
    premises.iter().any(|premise| {
        let Some((left, "=", right)) = formula_parts(premise) else {
            return false;
        };
        [(left, right), (right, left)].iter().any(|(one, other)| {
            matches!(one, Syntax::Variable(name) if tied.contains(name.as_str()))
                && matches!(other, Syntax::Constant(_))
                && other
                    .as_label()
                    .is_some_and(|case| listing.iter().any(|listed| listed == case))
        })
    })
}

/// The claim to write for a concept no claim is written for, through which
/// `variable`, or one tied to it by an equality, is read: where its definitions known here give cases of
/// `listing`, the first by its text whatever order the premises are in.
fn unclaimed(
    variable: &str,
    listing: &[String],
    premises: &[Syntax],
    relations: &Relations,
) -> Option<String> {
    let tied = tied_to(variable, premises);
    let mut claims = std::collections::BTreeSet::new();
    for premise in premises {
        let premise = super::view::unelected(premise);
        let Some((Some(subject), relation, value)) = fact_parts(&premise) else {
            continue;
        };
        let Some(claim) = relation
            .as_label()
            .and_then(|name| relations.fitting(name, subject, &value, false).ok())
            .filter(|claim| claim.concept)
        else {
            continue;
        };
        let mut found = Vec::new();
        kinds(&value, claim.reads(), &mut found);
        if found.iter().any(|(name, kind)| {
            tied.contains(name.as_str())
                && matches!(kind, Type::Enum(cases)
                    if cases.iter().all(|case| listing.contains(case)))
        }) {
            claims.insert(claim.to_write());
        }
    }
    claims.pop_first()
}

/// The refusal of `write`, which gives `variable` where `declared` stands,
/// a listing, and of which `types` says no type, as it is read through a
/// claim of `any` or a concept no claim is written for: what a retraction,
/// an entry under a key and a page's send are refused with, as an assertion
/// is ([`unlisted`]).
pub(crate) fn unsaid(
    write: &str,
    variable: &str,
    declared: &Type,
    types: &std::collections::BTreeMap<String, super::view::Bound>,
    premises: &[Syntax],
    relations: &Relations,
) -> Option<Error> {
    let Type::Enum(listing) = declared else {
        return None;
    };
    // A member of a value of no type said is typed by nothing.
    if !matches!(
        types.get(variable),
        None | Some(super::view::Bound::Typed(Type::Any))
    ) {
        return None;
    }
    if given_a_case(variable, listing, premises) {
        return None;
    }
    // What no fact reads, the value of a fallback, is not judged here (#1316).
    let tied = tied_to(variable, premises);
    let mut read = Vec::new();
    for premise in premises
        .iter()
        .filter(|premise| fact_parts(premise).is_some())
    {
        premise.variables(&mut read);
    }
    if !read.iter().any(|name| tied.contains(name.as_str())) {
        return None;
    }
    let claim = unclaimed(variable, listing, premises, relations);
    Some(Error::Unlisted(Box::new(crate::Unlisted {
        write: write.to_string(),
        variable: format!("?{variable}"),
        listing: declared.form().to_string(),
        bound: Type::Any.form().to_string(),
        claim,
        given: None,
    })))
}

/// The refusal of `write`, which writes `value` where `declared` stands,
/// where a `coalesce` gives it, or a part of it, and may give what
/// `declared` does not hold: `:huge` where the claim lists `#[:done :todo]`
/// ([`Error::Unlisted`]), text where it is a natural or a record
/// ([`Error::Mistyped`]).
///
/// What a `coalesce` gives is its source or its fallback, so both are held
/// to the claim. A variable is held where any one of what gives it is, since
/// it is what each of them gives: a read, a record or a value `=` ties to it,
/// and every `coalesce` of it. A record is held where each of its members is.
/// Of several refused, the first by its text is said, whatever order the
/// premises are in.
pub(crate) fn unheld(
    write: &str,
    value: &Syntax,
    declared: &Type,
    types: &std::collections::BTreeMap<String, super::view::Bound>,
    premises: &[Syntax],
    relations: &Relations,
) -> Option<Error> {
    if !premises.iter().any(|premise| coalesced(premise).is_some()) {
        return None;
    }
    let misfit = Giving::new(types, premises, relations)
        .misfits(value, declared)
        .into_iter()
        .find(|misfit| misfit.coalesced)?;
    let Misfit {
        declared,
        bound,
        variable,
        given,
        unclaimed: through,
        coalesced: _,
        fit: _,
    } = misfit;
    let kind = declared.form().to_string();
    let variable = format!("?{variable}");
    Some(match &declared {
        Type::Enum(listing) => Error::Unlisted(Box::new(crate::Unlisted {
            write: write.to_string(),
            variable,
            listing: kind,
            bound,
            claim: through.and_then(|name| unclaimed(&name, listing, premises, relations)),
            given,
        })),
        _ => Error::Mistyped(Box::new(crate::Mistyped {
            write: write.to_string(),
            variable,
            declared: kind,
            bound,
            folds: false,
            whole: None,
            given,
        })),
    })
}

/// The source and the fallback of `premise`, a `coalesce`, and the variable
/// it gives.
fn coalesced(premise: &Syntax) -> Option<(&Syntax, &Syntax, &str)> {
    let Some((Syntax::Map(entries), "coalesce", Syntax::Variable(result))) = formula_parts(premise)
    else {
        return None;
    };
    let part = |name: &str| {
        entries
            .iter()
            .find(|(key, _)| member(key) == Some(name))
            .map(|(_, value)| value)
    };
    Some((part("value")?, part("default")?, result))
}

/// What a value written into a claim may be that the claim does not hold.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Misfit {
    /// [`Fit::Open`] of what is read as `any` and may turn out to fit, and
    /// [`Fit::Not`] of the rest.
    pub(crate) fit: Fit,
    /// The type that does not hold it: the claim's, or its member's.
    pub(crate) declared: Type,
    /// What is given, as a refusal says it: its type, or the case written.
    pub(crate) bound: String,
    /// The variable written, or the one a `coalesce` gives; empty of a value
    /// written out in the head.
    pub(crate) variable: String,
    /// Whether a `coalesce` gives it.
    pub(crate) coalesced: bool,
    /// Which part of the `coalesce` it is and how to have it taken; `None`
    /// of a count, whose fallback no author wrote, and of what no `coalesce`
    /// gives.
    pub(crate) given: Option<String>,
    /// The variable a value that may be anything is read as.
    pub(crate) unclaimed: Option<String>,
}

impl Misfit {
    fn said(&self) -> (bool, String, &str, &str, Option<&str>) {
        (
            self.coalesced,
            self.declared.form().to_string(),
            &self.bound,
            &self.variable,
            self.given.as_deref(),
        )
    }
}

impl PartialOrd for Misfit {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Misfit {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.said().cmp(&other.said())
    }
}

pub(crate) type Misfits = std::collections::BTreeSet<Misfit>;

/// Which part of a `coalesce` a value is.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Part<'a> {
    /// `value` or `default`.
    word: &'static str,
    /// The variable the `coalesce` gives.
    result: &'a str,
    /// The source, where it is the fallback of one that is always there, so
    /// it is never given.
    unused: Option<&'a str>,
    /// Whether the notation wrote the `coalesce`, for a count.
    made: bool,
    /// Whether it is written out in the `coalesce` itself, which takes no
    /// record so: it is to be tied to a variable.
    direct: bool,
}

/// Where a value stands that a claim is asked to hold.
#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
struct Place<'a> {
    /// The part of a `coalesce` it is, or `None` where none gives it.
    part: Option<Part<'a>>,
    /// Whether a variable gives it.
    given: bool,
    /// Whether it is held by a record a variable is tied to, not by one
    /// written out in the head.
    whole: bool,
    /// Whether it is held by a record.
    inside: bool,
}

/// A variable asked of in a place, against a type by its text.
type Asked<'a> = (&'a str, String, Place<'a>);

/// What is known of a value so far.
#[derive(Clone, Default)]
struct Known {
    /// Whether the claim is proved to hold all it may be.
    held: bool,
    /// Where it is not, what it may be that the claim does not hold.
    found: Misfits,
}

/// What a walk of [`Giving`] looks for. Variables may give each other in a
/// ring, so each is walked until nothing more is known.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Step {
    /// What is held. A variable that rests on itself is not proved by that.
    Prove,
    /// What else there is, but for a variable nothing but itself gives.
    Collect,
    /// Such a variable is what it is read as.
    Settle,
}

/// Whether a claim holds what a rule writes into it: the one question every
/// way a value reaches a claim asks, written in the head, by an equality,
/// through a `coalesce`, a record whole or by its members.
/// [`misfits`](Self::misfits) says all a value may be that the claim does not
/// hold, and [`fit`] says the same of a type alone.
pub(crate) struct Giving<'a> {
    /// What each is but for what a `coalesce` gives it.
    read: std::collections::BTreeMap<String, super::view::Bound>,
    /// What each is.
    types: &'a std::collections::BTreeMap<String, super::view::Bound>,
    premises: &'a [Syntax],
    step: Step,
    known: std::collections::BTreeMap<Asked<'a>, Known>,
    /// Asked in this walk.
    seen: std::collections::BTreeSet<Asked<'a>>,
    /// The variables only they themselves give.
    rings: std::collections::BTreeSet<Asked<'a>>,
    /// Whether this walk came to know more.
    moved: bool,
}

impl<'a> Giving<'a> {
    /// Of the rule of `premises`, whose variables are bound to `types`.
    pub(crate) fn new(
        types: &'a std::collections::BTreeMap<String, super::view::Bound>,
        premises: &'a [Syntax],
        relations: &Relations,
    ) -> Self {
        let others: Vec<Syntax> = premises
            .iter()
            .filter(|premise| !matches!(formula_parts(premise), Some((_, "coalesce", _))))
            .cloned()
            .collect();
        Giving {
            read: super::view::types_checked(&others, relations, Claim::written),
            types,
            premises,
            step: Step::Prove,
            known: Default::default(),
            seen: Default::default(),
            rings: Default::default(),
            moved: false,
        }
    }

    /// All that `value`, written where `declared` stands, may be that
    /// `declared` does not hold; empty where it holds every value of it, or
    /// the check cannot tell.
    pub(crate) fn misfits(&mut self, value: &'a Syntax, declared: &Type) -> Misfits {
        self.known.clear();
        self.rings.clear();
        let mut answer = Known::default();
        for step in [Step::Prove, Step::Collect, Step::Settle] {
            self.step = step;
            if step == Step::Settle {
                self.rings = self
                    .known
                    .iter()
                    .filter(|(_, known)| !known.held && known.found.is_empty())
                    .map(|(asked, _)| asked.clone())
                    .collect();
                if self.rings.is_empty() {
                    break;
                }
            }
            loop {
                self.seen.clear();
                self.moved = false;
                answer = self.found(value, declared, Place::default());
                if !self.moved {
                    break;
                }
            }
            if answer.held {
                break;
            }
        }
        answer.found
    }

    fn found(&mut self, value: &'a Syntax, declared: &Type, mut at: Place<'a>) -> Known {
        let value = option(value).unwrap_or(value);
        if matches!(value, Syntax::Map(_)) {
            at.whole |= at.given;
        }
        let refused = |this: &Self| Known {
            held: false,
            found: Misfits::from([this.misfit(value, declared, at)]),
        };
        let held = Known {
            held: true,
            found: Misfits::new(),
        };
        let within = Place { inside: true, ..at };
        match (value, declared) {
            (Syntax::Variable(name), _) => self.of_variable(name, declared, at),
            (Syntax::Map(entries), Type::Record(members)) => {
                let mut all = held;
                for (name, field) in members {
                    let given = entries
                        .iter()
                        .find(|(key, _)| member(key) == Some(name.as_str()));
                    match given {
                        Some((_, given)) => all.and(self.found(given, &field.kind, within)),
                        None if !field.optional => all.and(refused(self)),
                        None => {}
                    }
                }
                // A key that names no member, `"k"` or a set's, is one more.
                if entries.iter().any(|(key, _)| {
                    !matches!(key, Syntax::Reference(rest) if rest == crate::pattern::REST)
                        && !member(key)
                            .is_some_and(|name| members.iter().any(|(known, _)| known == name))
                }) {
                    all.and(refused(self));
                }
                all
            }
            (Syntax::Map(entries), Type::Keyed { value: kind, .. }) => {
                let mut all = held;
                for (_, entry) in entries {
                    all.and(self.found(entry, kind, within));
                }
                all
            }
            _ if declared.misfit(value).is_some() => refused(self),
            _ => held,
        }
    }

    fn of_variable(&mut self, name: &'a str, declared: &Type, at: Place<'a>) -> Known {
        let asked = (name, declared.form().to_string(), at);
        let known = self.known.get(&asked).cloned().unwrap_or_default();
        if known.held || !self.seen.insert(asked.clone()) {
            return known;
        }
        let answer = self.asked(name, declared, at, self.rings.contains(&asked));
        let known = self.known.entry(asked).or_default();
        let before = (known.held, known.found.len());
        known.held = answer.held;
        if self.step != Step::Prove {
            known.found.extend(answer.found);
        }
        self.moved |= before != (known.held, known.found.len());
        known.clone()
    }

    /// What the premises say `name` is, held to `declared`; `ring` where
    /// nothing but itself gives it.
    fn asked(&mut self, name: &'a str, declared: &Type, at: Place<'a>, ring: bool) -> Known {
        let held = Known {
            held: true,
            found: Misfits::new(),
        };
        if self
            .read
            .get(name)
            .is_some_and(|bound| fit(declared, bound) == Fit::Held)
        {
            return held;
        }
        let tied = tied_to(name, self.premises);
        let mut found = Misfits::new();
        let mut given = false;
        for premise in self.premises {
            let answer = if let Some((source, fallback, result)) = coalesced(premise)
                && tied.contains(result)
            {
                let unused = match source {
                    Syntax::Variable(source) if self.always(source) => Some(source.as_str()),
                    _ => None,
                };
                // A count's own `coalesce` reads a variable no author can
                // write.
                let made = matches!(source, Syntax::Variable(source) if source.ends_with("fold]"));
                let place = |word, operand: &Syntax, unused| Place {
                    part: Some(Part {
                        word,
                        result,
                        unused,
                        made,
                        direct: !matches!(operand, Syntax::Variable(_)),
                    }),
                    given: true,
                    inside: false,
                    ..at
                };
                let mut answer = self.found(source, declared, place("value", source, None));
                answer.and(self.found(fallback, declared, place("default", fallback, unused)));
                answer
            } else if let Some((left, "=", right)) = formula_parts(premise)
                && let Some(value) = [(left, right), (right, left)]
                    .into_iter()
                    .find_map(|(one, other)| {
                        matches!(one, Syntax::Variable(one) if tied.contains(one.as_str()))
                            .then_some(other)
                    })
                    .filter(|value| !matches!(value, Syntax::Variable(_)))
            {
                let part = at.part.map(|part| Part {
                    direct: false,
                    ..part
                });
                let at = Place {
                    part,
                    given: true,
                    ..at
                };
                self.found(value, declared, at)
            } else {
                continue;
            };
            // It is what each of them gives, so one that is held holds it.
            if answer.held {
                return held;
            }
            given = true;
            found.extend(answer.found);
        }
        if given && !ring {
            return Known { held: false, found };
        }
        // What a ring is given by itself says nothing of it.
        let types = if ring { &self.read } else { self.types };
        let part = at.part;
        // One no premise says the type of may be anything.
        let anything = super::view::Bound::Typed(Type::Any);
        let bound = types.get(name).unwrap_or(&anything);
        let fit = fit(declared, bound);
        let said = match (declared, fit) {
            (_, Fit::Held) => None,
            (Type::Enum(_) | Type::Record(_), _) => Some(bound.said()),
            // The engine narrows what is written by its name to the type
            // asked, and not what a record written whole holds.
            (_, Fit::Open) => at.whole.then(|| bound.said()),
            (declared, Fit::Not) => super::view::unfit(declared, bound),
        };
        let narrowed = narrows(declared, bound);
        if let Some(bound) = said {
            let what = format!("?{name}, read as {bound}");
            let how = match declared {
                _ if !narrowed => format!(
                    "no read of ?{name} is a value of {}, so give another variable",
                    declared.form()
                ),
                Type::Enum(_) => {
                    crate::read_listed(&format!("?{name}"), &declared.form().to_string())
                }
                Type::Record(members) => format!(
                    "read ?{name} by its members and the type of each, `{}`, and tie a record of \
                     them to it by `=`",
                    by_member(members)
                ),
                Type::Word(word) if fit == Fit::Open => {
                    format!("read ?{name} as that type where it is read, `({word} ?{name})`")
                }
                _ => format!("read ?{name} through a concept of {}", declared.form()),
            };
            found.insert(Misfit {
                fit,
                declared: declared.clone(),
                bound,
                variable: part.map_or(name, |part| part.result).to_string(),
                coalesced: part.is_some(),
                given: part.and_then(|part| part.said(&what, &how)),
                unclaimed: Some(name.to_string()),
            });
        }
        Known {
            held: found.is_empty() && !ring,
            found,
        }
    }

    /// `value`, written out in `at`, which `declared` does not hold.
    fn misfit(&self, value: &Syntax, declared: &Type, at: Place<'a>) -> Misfit {
        let part = at.part;
        let kind = super::view::Bound::Written(value.clone()).said();
        // A case is said as written, and of any other value its type.
        let bound = match declared {
            Type::Enum(_) if value.as_label().is_some() => value.to_string(),
            _ => kind.clone(),
        };
        let what = match value.to_string() {
            written if written == bound => format!("`{written}`"),
            written => format!("`{written}`, which is {kind}"),
        };
        let how = match declared {
            Type::Enum(_) => "write one of the cases in its place".to_string(),
            _ => format!("write a value of {} in its place", declared.form()),
        };
        let record = at.inside || matches!(declared, Type::Record(_) | Type::Keyed { .. });
        let how = match part {
            Some(part) if part.direct && record => format!(
                "{how}, and tie the whole to a variable by `=`, `(?f = {{...}})`, which the \
                 `coalesce` takes"
            ),
            _ => how,
        };
        Misfit {
            fit: Fit::Not,
            declared: declared.clone(),
            bound,
            variable: part.map_or("", |part| part.result).to_string(),
            coalesced: part.is_some(),
            given: part.and_then(|part| part.said(&what, &how)),
            unclaimed: None,
        }
    }

    /// Whether a premise binds `name` in every match: a fact reads it, and
    /// not where it may be missing.
    fn always(&self, name: &str) -> bool {
        fn reads(value: &Syntax, name: &str) -> bool {
            if option(value).is_some() {
                return false;
            }
            match value {
                Syntax::Variable(read) => read == name,
                Syntax::Map(entries) => entries.iter().any(|(_, value)| reads(value, name)),
                Syntax::Application(_, operand) => {
                    operand.items.iter().any(|value| reads(value, name))
                }
                _ => false,
            }
        }
        self.premises.iter().any(|premise| {
            fact_parts(premise).is_some_and(|(subject, _, value)| {
                matches!(subject, Some(Syntax::Variable(subject)) if subject == name)
                    || reads(&value, name)
            })
        })
    }
}

impl Known {
    /// What holds this and `other` holds both.
    fn and(&mut self, other: Known) {
        self.held &= other.held;
        self.found.extend(other.found);
    }
}

/// Whether a read of `bound` can be typed as `declared` where it is read, so
/// that it takes what fits and leaves the rest.
fn narrows(declared: &Type, bound: &super::view::Bound) -> bool {
    use super::view::Bound;
    let narrowed = |kind: &Type| match (declared, kind) {
        (_, Type::Any) => true,
        (Type::Enum(_), Type::Keyword) => true,
        (Type::Enum(_), Type::Word(word)) => word == "entity",
        // Each member is to be read, as its type.
        (Type::Record(members), Type::Record(read)) => members.iter().all(|(name, field)| {
            let read = read.iter().find(|(known, _)| known == name);
            read.is_some_and(|(_, read)| narrows(&field.kind, &Bound::Typed(read.kind.clone())))
        }),
        (declared, kind) => super::claim::meets(declared, kind),
    };
    match bound {
        Bound::Typed(kind) => narrowed(kind),
        Bound::All(kinds) => kinds.iter().all(narrowed),
        Bound::Tied(each) => each.iter().all(|bound| narrows(declared, bound)),
        _ => false,
    }
}

/// A read of a record by its members, each as its type:
/// `{:a (text ?a) :b (option (natural ?b))}`.
fn by_member(members: &[(String, super::claim::Field)]) -> String {
    let members: Vec<String> = members
        .iter()
        .map(|(name, field)| {
            let read = match &field.kind {
                Type::Any | Type::Record(_) | Type::Keyed { .. } => format!("?{name}"),
                kind => format!("({} ?{name})", kind.form()),
            };
            match field.optional {
                true => format!(":{name} (option {read})"),
                false => format!(":{name} {read}"),
            }
        })
        .collect();
    format!("{{{}}}", members.join(" "))
}

impl Part<'_> {
    /// Why the write is not taken for this part, `what` it is, and `how` to
    /// have it taken.
    fn said(&self, what: &str, how: &str) -> Option<String> {
        if self.made {
            return None;
        }
        let gives = format!(
            "a `coalesce` gives ?{}, and its {} is {what}",
            self.result, self.word
        );
        Some(match self.unused {
            Some(source) => format!(
                "{gives}: {how}. Its value ?{source} is always there, so the default is given \
                 only where ?{source} is read as `(option ?{source})`"
            ),
            None => format!("{gives}: {how}"),
        })
    }
}

/// Whether a claim holds what is written into it ([`fit`]), the better first.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub(crate) enum Fit {
    /// It holds every value there may be.
    Held,
    /// It holds a value that turns out to fit, as one read as `any` may.
    /// Only a read the engine narrows to the type keeps the others out.
    Open,
    /// It does not hold it, or not every one.
    Not,
}

/// Whether `declared` holds every value of `bound`, as far as the check can
/// tell.
pub(crate) fn fit(declared: &Type, bound: &super::view::Bound) -> Fit {
    use super::view::Bound;
    match (declared, bound) {
        (Type::Any, _) => Fit::Held,
        (_, Bound::Typed(Type::Any)) => Fit::Open,
        // Read as each of these, it is a value of all.
        (_, Bound::All(kinds)) => kinds
            .iter()
            .map(|kind| fit(declared, &Bound::Typed(kind.clone())))
            .min()
            .unwrap_or(Fit::Not),
        (_, Bound::Tied(each)) => each
            .iter()
            .map(|bound| fit(declared, bound))
            .min()
            .unwrap_or(Fit::Not),
        (Type::Enum(listing), Bound::Typed(Type::Enum(cases)))
            if cases.iter().all(|case| listing.contains(case)) =>
        {
            Fit::Held
        }
        (Type::Enum(_), Bound::Typed(_)) => Fit::Not,
        // A record holds one that has each member it requires, no other, and
        // each of a type it holds.
        (Type::Record(members), Bound::Typed(Type::Record(read))) => {
            if read
                .iter()
                .any(|(name, _)| !members.iter().any(|(known, _)| known == name))
            {
                return Fit::Not;
            }
            members
                .iter()
                .map(
                    |(name, field)| match read.iter().find(|(known, _)| known == name) {
                        Some((_, read)) if read.optional && !field.optional => Fit::Not,
                        Some((_, read)) => fit(&field.kind, &Bound::Typed(read.kind.clone())),
                        None if field.optional => Fit::Held,
                        None => Fit::Not,
                    },
                )
                .max()
                .unwrap_or(Fit::Held)
        }
        // One written out is asked of member by member ([`Giving`]).
        (Type::Record(_), _) => Fit::Not,
        (declared, bound) => match super::view::unfit(declared, bound) {
            None => Fit::Held,
            Some(_) => Fit::Not,
        },
    }
}

/// The first write of `asserted` whose value, or a member of its record,
/// is a variable its claim types with a listing, `#[:low :mid :high]`, and
/// which the premises `when` do not bind to a listed case
/// ([`Error::Unlisted`]): a case the listing does not list, `:huge`,
/// would be stored under the listed type, which no write of a constant
/// may do. A variable is bound to a listed case by a fact read through a
/// listing within the claim's, or by an equality with a listed case or
/// with a variable so bound; one bound otherwise, by a read of a wider
/// type (an `entity` field of a command), an equality with such a
/// variable, or a formula's or a resolver's output, is refused. It
/// holds of an `induce`'s writes and of what a `deduce` concludes alike.
fn unlisted(
    asserted: &[ClaimedWrite],
    when: &[Premise],
    premises: &[Syntax],
    relations: &Relations,
) -> Option<Refusal> {
    // What binds a variable.
    #[derive(Clone, PartialEq)]
    enum Bound<'a> {
        // A fact read of this type.
        Read(&'a Type),
        // A constant an equality gives.
        Constant(Syntax),
        // The output of the formula or resolver named.
        Output(String),
        // One premise's read, of which every claim kept under its
        // attribute is a listing: the cases they list between them, any
        // of which may be stored. A value several premises read is a case
        // each of them may answer.
        Cases(std::collections::BTreeSet<&'a String>),
    }
    let mut bound: Vec<(String, Bound)> = Vec::new();
    fn add<'a>(bound: &mut Vec<(String, Bound<'a>)>, name: &str, by: Bound<'a>) {
        if !bound.iter().any(|(held, was)| held == name && *was == by) {
            bound.push((name.to_string(), by));
        }
    }
    // A read typed by a listing answers its cases alone, whatever its
    // claims list.
    let typed_by: Vec<(String, Type)> = when
        .iter()
        .flat_map(|premise| match premise {
            Premise::Fact(fact) => listings(&fact.is),
            Premise::Type { .. } => listings(&premise.form()),
            _ => Vec::new(),
        })
        .collect();
    // One that stands alone, `(#[:open :done] ?v)`, says it of the value
    // whichever fact reads it.
    let alone: Vec<(String, Type)> = when
        .iter()
        .filter(|premise| matches!(premise, Premise::Type { .. }))
        .flat_map(|premise| listings(&premise.form()))
        .collect();
    for (name, kind) in &typed_by {
        add(&mut bound, name, Bound::Read(kind));
        if let Type::Enum(cases) = kind {
            add(&mut bound, name, Bound::Cases(cases.iter().collect()));
        }
    }
    for premise in when {
        match premise {
            Premise::Fact(fact) => {
                let super::primitive::The::Attribute(attribute) = &fact.the else {
                    continue;
                };
                let mut read: std::collections::BTreeMap<String, Vec<&Type>> = Default::default();
                for claim in relations.kept_under(attribute) {
                    let mut found = Vec::new();
                    kinds(&fact.is, claim.written(), &mut found);
                    let mut typed = listings(&fact.is);
                    typed.extend(alone.iter().cloned());
                    found.retain(|(name, _)| !typed.iter().any(|(listed, _)| listed == name));
                    for (name, kind) in found {
                        add(&mut bound, &name, Bound::Read(kind));
                        read.entry(name).or_default().push(kind);
                    }
                }
                for (name, kinds) in read {
                    let listings: Option<Vec<&[String]>> = kinds
                        .iter()
                        .map(|kind| match kind {
                            Type::Enum(cases) => Some(&**cases),
                            _ => None,
                        })
                        .collect();
                    if let Some(listings) = listings {
                        let cases = listings.into_iter().flatten().collect();
                        add(&mut bound, &name, Bound::Cases(cases));
                    }
                }
            }
            Premise::Formula { name, output, .. } | Premise::Resolver { name, output, .. } => {
                let mut found = Vec::new();
                output.variables(&mut found);
                for variable in found {
                    add(&mut bound, &variable, Bound::Output(name.clone()));
                }
            }
            _ => {}
        }
    }
    // An equality binds each side as the other is bound, until nothing
    // more is.
    loop {
        let before = bound.len();
        for premise in when {
            let Premise::Constraint { left, name, right } = premise else {
                continue;
            };
            if name != "=" {
                continue;
            }
            for (one, other) in [(left, right), (right, left)] {
                let Syntax::Variable(variable) = one else {
                    continue;
                };
                match other {
                    Syntax::Variable(from) => {
                        let from: Vec<Bound> = bound
                            .iter()
                            .filter(|(held, _)| held == from)
                            .map(|(_, by)| by.clone())
                            .collect();
                        for by in from {
                            add(&mut bound, variable, by);
                        }
                    }
                    Syntax::Constant(_) => {
                        add(&mut bound, variable, Bound::Constant(other.clone()))
                    }
                    _ => {}
                }
            }
        }
        if bound.len() == before {
            break;
        }
    }
    for ClaimedWrite {
        member,
        value,
        claim,
    } in asserted
    {
        let mut written = Vec::new();
        kinds(value, &claim.value, &mut written);
        for (variable, kind) in written {
            let Type::Enum(listing) = kind else {
                continue;
            };
            let bindings: Vec<&Bound> = bound
                .iter()
                .filter(|(name, _)| *name == variable)
                .map(|(_, by)| by)
                .collect();
            let listed = |by: &&Bound| match by {
                Bound::Read(Type::Enum(cases)) => cases.iter().all(|case| listing.contains(case)),
                Bound::Constant(constant) => constant
                    .as_label()
                    .is_some_and(|case| listing.iter().any(|listed| listed == case)),
                _ => false,
            };
            // The cases every read of it may answer, of several reads.
            let common = bindings
                .iter()
                .filter_map(|by| match by {
                    Bound::Cases(cases) => Some(cases.clone()),
                    _ => None,
                })
                .reduce(|one, other| one.intersection(&other).copied().collect())
                .filter(|cases| !cases.is_empty());
            if bindings.is_empty()
                || bindings.iter().any(listed)
                || common
                    .as_ref()
                    .is_some_and(|cases| cases.iter().all(|case| listing.contains(case)))
            {
                continue;
            }
            let reads = bindings
                .iter()
                .filter(|by| matches!(by, Bound::Read(Type::Enum(_))))
                .count();
            // Every read of it, in one order whatever order the premises
            // are in: a listing as written where it is the one read, and
            // the cases several listings have in common where they have any.
            let shared = common.as_ref().filter(|_| reads > 1).map(|cases| {
                let cases = cases.iter().map(|case| (*case).clone());
                Type::Enum(cases.collect()).form().to_string()
            });
            let said: std::collections::BTreeSet<String> = bindings
                .iter()
                .filter_map(|by| match by {
                    // Said by the reads it is of.
                    Bound::Cases(_) => None,
                    Bound::Read(Type::Enum(_)) if shared.is_some() => None,
                    Bound::Read(kind) if reads > 1 => Some(
                        super::claim::common(&[(*kind).clone()])
                            .as_ref()
                            .unwrap_or(kind)
                            .form()
                            .to_string(),
                    ),
                    Bound::Read(kind) => Some(kind.form().to_string()),
                    Bound::Constant(constant) => Some(constant.to_string()),
                    Bound::Output(name) if name == "entity-from" => Some("entity".to_string()),
                    Bound::Output(name) => Some(format!("the output of `{name}`")),
                })
                .chain(shared.clone())
                .collect();
            let said = said.into_iter().collect::<Vec<_>>().join(" and ");
            return Some((
                member.written(&[]),
                Error::Unlisted(Box::new(crate::Unlisted {
                    write: member.form.to_string(),
                    variable: format!("?{variable}"),
                    listing: kind.form().to_string(),
                    bound: said,
                    claim: unclaimed(&variable, listing, premises, relations),
                    given: None,
                })),
            ));
        }
    }
    None
}

/// `premise`, a premise of `:when` resolved, with each fact its value
/// holds resolved: a handler in markup, `(?view = [:input {:onchange
/// (?invocation :grocery/toggle {:item ?item})}])`, is a fact to
/// assert when the event fires, a fact inside a value
/// (`guide/src/definitions.md`, "Resolving and inlining", E3). It
/// resolves through its claim as a fact a rule writes does: the write,
/// `(:channel claim-one {:the :demo.grocery/toggle :of ?invocation
/// :is {:item ?item}})`, stands where the handler was written. What
/// derives its entity, when it was written with none, is among the
/// premises already ([`super::subject`]). A refusal of a handler is said at the
/// handler as written. How a handler is kept in a stored value is
/// [`super::handler`]'s.
fn sends(
    premise: Premise,
    member: &Member,
    relations: &Relations,
) -> Result<(Premise, Vec<Use>), Refusal> {
    let Premise::Constraint { left, name, right } = premise else {
        return Ok((premise, Vec::new()));
    };
    let mut sent = Vec::new();
    let right = match name.as_str() {
        "=" => within(
            &right,
            member,
            vec![Segment::Item(1)],
            vec![Syntax::Constant(Value::UnsignedInt(2u64.into()))],
            relations,
            &mut sent,
        )?,
        _ => right,
    };
    Ok((Premise::Constraint { left, name, right }, sent))
}

/// `value`, written at `at` inside `member` and at `inside` inside the
/// part it produced, with each fact an attribute of it holds resolved
/// as a write ([`sends`]).
fn within(
    value: &Syntax,
    member: &Member,
    at: Vec<Segment>,
    inside: Vec<Syntax>,
    relations: &Relations,
    sent: &mut Vec<Use>,
) -> Result<Syntax, Refusal> {
    let place = |at: usize| Syntax::Constant(Value::UnsignedInt((at as u64).into()));
    // A spread of rows, as the check reads it (`view/shape/spread.rs`),
    // holds markup as an element does: a handler in its row is resolved
    // where it stands. What repeats it is the asking's (`super::ask`) or,
    // in a rule, refused where it is compiled.
    if let Syntax::Application(operator, operand) = value
        && crate::view::shape::spread::is_rows(value)
    {
        let items = operand
            .items
            .iter()
            .enumerate()
            .map(|(index, item)| {
                within(
                    item,
                    member,
                    super::joined(&at, [Segment::Item(index)]),
                    [inside.clone(), vec![place(index)]].concat(),
                    relations,
                    sent,
                )
            })
            .collect::<Result<_, _>>()?;
        return Ok(Syntax::Application(
            operator.clone(),
            crate::syntax::Parameters {
                items,
                terms: Default::default(),
            },
        ));
    }
    Ok(match value {
        Syntax::Tuple(items) => Syntax::Tuple(
            items
                .iter()
                .enumerate()
                .map(|(index, item)| {
                    within(
                        item,
                        member,
                        super::joined(&at, [Segment::Item(index)]),
                        [inside.clone(), vec![place(index)]].concat(),
                        relations,
                        sent,
                    )
                })
                .collect::<Result<_, _>>()?,
        ),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .enumerate()
                .map(|(index, (key, entry))| {
                    let path = super::joined(&at, [Segment::Value(index)]);
                    let named = super::member(key).map_or_else(|| key.clone(), keyword);
                    let inside = [inside.clone(), vec![named]].concat();
                    if is_fact(entry) && matches!(Fact::read(entry), Ok(None)) {
                        let handler = Member::at(entry.clone(), member.written(&path));
                        // A handler is refused at the handler as
                        // written: one written with no subject,
                        // `(:relation {…})`, was given one, so its parts
                        // are not where the fact has them.
                        let (fact, mut used) = fact(&handler, relations, Role::Write)
                            .map_err(|(_, error)| (member.written(&path), error))?;
                        used.inside = inside;
                        sent.push(used);
                        return Ok((key.clone(), fact.form()));
                    }
                    Ok((
                        key.clone(),
                        within(entry, member, path, inside, relations, sent)?,
                    ))
                })
                .collect::<Result<_, Refusal>>()?,
        ),
        other => other.clone(),
    })
}

/// The primitive fact `member` already is, where it is one.
fn primitive_fact(member: &Member) -> Result<Option<Fact>, Refusal> {
    Fact::read(&member.form).map_err(|error| (member.written(&[]), error))
}

/// A premise, one under `(unless …)` or not, and its use where it names a
/// relation.
pub(crate) fn premise(
    member: &Member,
    relations: &Relations,
) -> Result<(Premise, Option<Use>), Refusal> {
    if let Some(fact) = primitive_fact(member)? {
        placed(&fact, member)?;
        return Ok((Premise::Fact(Box::new(fact)), None));
    }
    if is_fact(&member.form) {
        let (fact, used) = fact(member, relations, Role::Read)?;
        placed(&fact, member)?;
        return Ok((Premise::Fact(Box::new(fact)), Some(used)));
    }
    if typed(&member.form).is_some() || formula_parts(&member.form).is_some() {
        if let Some((input, _, output)) = formula_parts(&member.form)
            && let Some(error) = [input, output]
                .into_iter()
                .find_map(|side| super::claim::unquoted(None, side))
        {
            return Err((member.written(&[]), error));
        }
        let premise = Premise::read(&member.form).map_err(|error| (member.written(&[]), error))?;
        if let Premise::Constraint { name, right, .. } = &premise
            && name == "coalesce"
            && super::written_type(right).is_some()
        {
            return Err((
                member.written(&[]),
                Error::Refused(format!(
                    "{right} is not a term: a `coalesce` gives a variable, `?t`, of the type of \
                     the concept it is written into"
                )),
            ));
        }
        formula(&premise).map_err(|error| (member.written(&[]), error))?;
        return derivation(premise, member, relations);
    }
    Err((
        member.written(&[]),
        Error::Refused(format!(
            "{} is no fact, formula or constraint: a premise is `(subject :relation value)`, \
             `(input name output)` or `(term name term)`",
            member.form
        )),
    ))
}

/// `premise` with the relation the derivation of an invocation names,
/// `({:relation :todo/create :payload {…}} entity-from ?invocation)`,
/// resolved: its short name the attribute of the claim the payload fits,
/// and the payload typed as a write of that claim holds it
/// ([`super::claim::invocation`]), with the use of the relation. A
/// relation already written as an attribute, `:app.todo/create`, is
/// kept as it is.
fn derivation(
    premise: Premise,
    member: &Member,
    relations: &Relations,
) -> Result<(Premise, Option<Use>), Refusal> {
    let Premise::Formula {
        input: Syntax::Map(entries),
        name,
        output,
    } = &premise
    else {
        return Ok((premise, None));
    };
    if name != "entity-from" {
        return Ok((premise, None));
    }
    let get = |wanted: &str| {
        entries
            .iter()
            .position(|(key, _)| super::member(key) == Some(wanted))
    };
    let (Some(relation_at), Some(payload_at)) = (get("relation"), get("payload")) else {
        return Ok((premise, None));
    };
    let Some(short) = entries[relation_at].1.as_label() else {
        return Ok((premise, None));
    };
    let attribute = short
        .split_once('/')
        .is_some_and(|(domain, _)| domain.contains('.'));
    if attribute && relations.claims(short).is_empty() {
        return Ok((premise, None));
    }
    let payload = &entries[payload_at].1;
    let claim = relations
        .fitting(short, output, payload, false)
        .map_err(|(_, error)| (member.written(&[]), error))?;
    let used = Use {
        name: keyword(short),
        refers: vec![claim.refers()],
        produced: (String::new(), 0),
        inside: Vec::new(),
        args: None,
    };
    let derived = super::claim::invocation(
        &claim.the,
        &annotate(payload, &claim.value, false, Role::Write),
        output,
    );
    Ok((derived, Some(used)))
}

/// Whether `fact`, read or written as `member` was written, names a
/// layer there can be: a constant layer's name says it is one,
/// `memory:`, `session:` or `channel:`, or a name under one of them.
/// Any other names no layer: the engine refuses a rule naming one at
/// install, so it is refused here, where the author wrote it
/// ([`Error::UnknownLayer`]).
fn placed(fact: &Fact, member: &Member) -> Result<(), Refusal> {
    match &fact.layer {
        Syntax::Constant(Value::Entity(layer)) if !crate::primitive::is_layer(layer.as_str()) => {
            Err((
                member.written(&[]),
                Error::UnknownLayer(member.form.to_string(), layer.to_string()),
            ))
        }
        _ => Ok(()),
    }
}

/// Whether the formula or constraint `premise` names one there is.
pub(crate) fn formula(premise: &Premise) -> Result<(), Error> {
    let Premise::Formula { name, .. } = premise else {
        return Ok(());
    };
    let tree = premise.form();
    match name.as_str() {
        "entity-from" => match premise {
            Premise::Formula {
                input: Syntax::Map(_),
                ..
            } => Ok(()),
            Premise::Formula { input, .. } => Err(Error::Refused(format!(
                "{tree} derives an entity from {input}: `entity-from` takes a record, \
                 `({{:todo ?t}} entity-from ?e)`"
            ))),
            _ => Ok(()),
        },
        engine if ENGINE_FORMULAS.iter().any(|(known, _)| *known == engine) => Ok(()),
        source if crate::compile::cells(source).is_some() => Ok(()),
        "count" => Err(Error::Unsupported(format!(
            "{tree} counts the rows its premises match: say what is counted, `(?l :list/item* ?t) \
             (?n = (count ?t))`, or count it in a rule's head, `(rule (deduce (?l :list/size \
             (count ?t))) (?l :list/item* ?t))`"
        ))),
        asked if crate::supplied::NAMES.contains(&asked) => Err(Error::Unsupported(format!(
            "{tree} applies the formula {asked}, which is asked in a `select` alone: its code is \
             the notation's, and no stored rule can hold it"
        ))),
        other => Err(Error::unknown_formula(&tree.to_string(), other)),
    }
}

/// The fact `member`, a fact of one relation in short names, resolves
/// to as `role`, and its use. A fact written with no entity that was
/// given none ([`super::subject`]), one a rule retracts, is refused
/// ([`Error::Subjectless`]).
pub(crate) fn fact(
    member: &Member,
    relations: &Relations,
    role: Role,
) -> Result<(Fact, Use), Refusal> {
    resolved(member, relations, role).map(|(fact, used, _)| (fact, used))
}

/// Whether `layer` is the channel, or a named one, `channel:outbox`.
pub(crate) fn is_channel(layer: &Syntax) -> bool {
    layer.as_label() == Some(crate::primitive::CHANNEL)
        || matches!(layer, Syntax::Constant(Value::Entity(at)) if at.as_str().starts_with("channel:"))
}

/// [`fact`], and the claim it resolved through.
fn resolved(
    member: &Member,
    relations: &Relations,
    role: Role,
) -> Result<(Fact, Use, Claim), Refusal> {
    let form = &member.form;
    let Some((subject, relation, value)) = fact_parts(form) else {
        return Err((
            member.written(&[]),
            Error::Refused(format!("{form} is no fact of one relation")),
        ));
    };
    let value = &value;
    // Every fact names its entity: one written with none was given its
    // own before this ([`super::subject`]), and one left with none is no
    // fact, but for a premise, `(:todo/toggle! {:item ?todo})`, which
    // reads as `(_ :todo/toggle! {:item ?todo})` of any claim: whatever
    // its subject.
    let commanded = role == Role::Read
        && relation
            .as_label()
            .is_some_and(|name| !relations.claims(name).is_empty());
    let subject = match subject {
        Some(subject) => subject,
        None if commanded => &Syntax::Blank,
        // A relation no claim declares is said to be that first.
        None if relation
            .as_label()
            .is_some_and(|name| relations.claims(name).is_empty()) =>
        {
            let name = relation.as_label().unwrap_or_default();
            return Err((
                member.written(&[Segment::Operator]),
                relations.undeclared(name),
            ));
        }
        // The entity named, the retract of a command is refused all the
        // same, so that is what is said of it.
        None if role == Role::Retract
            && (relation.as_label().is_some_and(|name| name.ends_with('!'))
                || super::applied_layer(form).is_some_and(is_channel)) =>
        {
            return Err((
                member.written(&[Segment::Operator]),
                super::compile::retracts_a_command(&format!("(retract {form})")),
            ));
        }
        None => {
            return Err((
                member.written(&[Segment::Operator]),
                Error::Subjectless(form.to_string()),
            ));
        }
    };
    let (relation_at, value_at) = (vec![Segment::Item(0)], vec![Segment::Item(1)]);
    if let Syntax::Variable(name) = relation {
        return Err((
            member.written(&relation_at),
            Error::Refused(format!(
                "{form} names its relation by ?{name}: a relation is named by a keyword, \
                 `:todo/title`"
            )),
        ));
    }
    let Some(name) = relation.as_label() else {
        return Err((
            member.written(&relation_at),
            Error::Refused(format!(
                "{form} names the relation {relation}: it is a keyword"
            )),
        ));
    };
    if name == crate::supplied::SYNTAX {
        return Err((
            member.written(&relation_at),
            Error::Unsupported(format!(
                "{form} asks for the form of a definition, which is asked in a `select` alone: \
                 its code is the notation's, and no stored rule can hold it"
            )),
        ));
    }
    let claim = relations
        .fitting(name, subject, value, role == Role::Retract)
        .map_err(|(part, error)| {
            let inside = match part {
                Some(_) => value_at.clone(),
                None => relation_at.clone(),
            };
            (member.written(&inside), error)
        })?;
    let at_value = || member.written(&value_at);
    if role != Role::Read {
        written(form, name, value, claim).map_err(|error| (at_value(), error))?;
    }
    // A claim kept in the channel, a command's, is kept in any channel:
    // an inductive rule's assert may put it in a named one, `:in
    // channel:outbox` (the command contract of 2026-12-14), and a read
    // read it there. A handler's send still names no layer
    // ([`Claim::in_channel`]).
    let channel_named = |at: &Syntax| {
        claim.in_channel()
            && role != Role::Conclude
            && matches!(at, Syntax::Constant(Value::Entity(layer))
                if layer.as_str().strip_prefix("channel:").is_some_and(|name| !name.is_empty()))
    };
    // `:in _` reads in any layer, each layer's value a row, as `:in ?layer`
    // does and binds it ([`AnyLayer`]). A write names one layer: `_` there
    // is refused, `Error::Unplaced`.
    let at_layer = || {
        member.written(&[Segment::Item(match super::subjectless(form) {
            true => 2,
            false => 3,
        })])
    };
    let layer = if let Some(at) = super::applied_layer(form) {
        // `!` is the channel (R46): a `!` fact names no layer beside it.
        if relations.sent(name) {
            return Err((at_layer(), Error::Sent(form.to_string())));
        }
        if *at == Syntax::Blank && role == Role::Write {
            return Err((at_layer(), Error::Unplaced(form.to_string())));
        }
        if !matches!(at, Syntax::Variable(_) | Syntax::Constant(Value::Entity(_)))
            && !(*at == Syntax::Blank && matches!(role, Role::Read | Role::Retract))
            || claim
                .layer
                .as_ref()
                .is_some_and(|fixed| at != &keyword(fixed) && !channel_named(at))
        {
            return Err((
                at_layer(),
                Error::Refused(format!(
                    "{form} needs a layer compatible with its declaration"
                )),
            ));
        }
        // What a view concludes is in the primary, and nothing else is held
        // under its relation, so a read of it in another layer would find
        // nothing: the layer is named on the premises that read there.
        if role == Role::Read
            && at.as_label() != Some(crate::primitive::MEMORY)
            && !is_channel(at)
            && let Some(relation) = relations.viewed(&claim.the)
        {
            return Err((at_layer(), Error::InNoLayer(relation, at.to_string())));
        }
        at.clone()
    } else {
        match (&claim.layer, role) {
            (Some(layer), _) => keyword(layer),
            (None, Role::Write | Role::Retract) => keyword(crate::primitive::MEMORY),
            // A read naming no layer reads the primary, in a definition
            // as anywhere, whatever layer the definition is read in.
            (None, Role::Read) => keyword(crate::primitive::MEMORY),
            (None, Role::Conclude) => Syntax::Blank,
        }
    };
    // A view, and a concept no claim is declared for, is read and never
    // written: a write of the attribute it derives into is refused here,
    // where the author can act on it, naming the relations it reads, which
    // are what is written. One a claim is declared for is written as any
    // relation is. A write into the channel, `(:item/card! {…})` or `:in
    // channel:…`, is not refused: a page's host checks a handler's send
    // again each time it fires, so refusing it would break a handler
    // accepted before the concept was defined. A read of the relation in
    // no layer sees the send for the round it holds, a recursive
    // concept's own premise among them (to confirm: refusing the concept
    // instead where a handler sends into its claim).
    let channel = is_channel(&layer);
    if matches!(role, Role::Write | Role::Retract)
        && !channel
        && let Some(error) = relations.derived_write(&claim.the, form)
    {
        return Err((member.written(&relation_at), error));
    }
    // A read that elects, `(?t :todo/label* (min ?label))`, reads the
    // relation's least or greatest value of its subject: one value a
    // subject, whatever the claim holds.
    let elected = match role {
        Role::Read => [("min", Selector::Min), ("max", Selector::Max)]
            .into_iter()
            .find_map(|(word, selector)| {
                super::wrapped(value, word)
                    .filter(|inner| matches!(inner, Syntax::Variable(_)))
                    .map(|inner| (inner, selector))
            }),
        _ => None,
    };
    // A relation of one value a subject has nothing to elect among, in
    // one layer or, read in any, in each (R45). A collection read whole is
    // refused below, elected or not.
    if let Some((_, selector)) = elected
        && claim.selector() == Selector::One
        && !matches!(claim.value, Type::Keyed { .. })
    {
        let word = match selector {
            Selector::Min => "min",
            _ => "max",
        };
        return Err((
            at_value(),
            Error::ElectsOne(form.to_string(), format!(":{name}"), word.to_string()),
        ));
    }
    let record = role == Role::Read && matches!(claim.value, Type::Record(_));
    let value = &super::without_any(elected.map_or(value, |(inner, _)| inner), record);
    let (the, is) = match &claim.value {
        Type::Keyed { value: kind, .. } => {
            let Syntax::Map(entries) = value else {
                return Err((
                    at_value(),
                    Error::Unsupported(format!(
                        "{form} gives `:{name}` {value}: an entry of a keyed collection is \
                         written `{{key value}}`; the collection bound whole is a later step"
                    )),
                ));
            };
            let [(key, entry)] = entries.as_slice() else {
                return Err((
                    at_value(),
                    Error::Refused(format!(
                        "{form} gives `:{name}` {value}: a fact names one entry, `{{key value}}`"
                    )),
                ));
            };
            match unkeyed(&claim.value, key) {
                None => {}
                Some(Unkeyed::Position) => {
                    return Err((
                        at_value(),
                        Error::Unpositioned(form.to_string(), key.to_string()),
                    ));
                }
                Some(Unkeyed::Name) => {
                    return Err((
                        at_value(),
                        Error::Refused(format!(
                            "{form} keys an entry by {key}: a key is text, a keyword or a variable"
                        )),
                    ));
                }
            }
            (
                The::Entry {
                    domain: claim.the.clone(),
                    // A keyword written as a map's key reads as a name:
                    // it is the keyword it was written as.
                    key: match key {
                        Syntax::Reference(name) => keyword(name),
                        other => other.clone(),
                    },
                    by: match claim.value.positional() {
                        true => crate::primitive::Keyed::Position,
                        false => crate::primitive::Keyed::Name,
                    },
                },
                declared(annotate(entry, kind, !claim.concept, role), kind, role),
            )
        }
        kind => (
            The::Attribute(claim.the.clone()),
            declared(annotate(value, kind, !claim.concept, role), kind, role),
        ),
    };
    let fact = Fact {
        layer,
        selector: elected.map_or(claim.selector(), |(_, selector)| selector),
        the,
        of: subject.clone(),
        is,
        deduced: None,
    };
    let used = Use {
        name: keyword(name),
        refers: vec![claim.refers()],
        produced: (String::new(), 0),
        inside: Vec::new(),
        args: claim.concept.then(|| value.clone()),
    };
    Ok((fact, used, claim.clone()))
}

/// `written`, the value a write gives a field of `kind`, said to be of
/// the field's type where that is a sized number type, `(natural8 ?k)`: the
/// rule's head then declares the type (`as`), and the engine keeps the value
/// the head concludes or writes as the type reads it, whatever bound it
/// (`dialog_query`'s write view, at run time): nothing past the size's
/// range, as the guide's Numbers section says writes go through the lens
/// reads do. A read, and a write into any other type, is as `annotate` left
/// it.
fn declared(written: Syntax, kind: &Type, role: Role) -> Syntax {
    let sized = kind.word().filter(|word| sized_number(word));
    match (role, sized, &written) {
        (Role::Write | Role::Conclude, Some(word), Syntax::Variable(_)) => {
            super::apply(word, vec![written])
        }
        _ => written,
    }
}

/// `written`, the value an effect or an assert stores in a field of
/// `kind`, a retraction takes out of one, or a number a rule concludes there,
/// said to be of the field's type where that is a number type, sized or not,
/// `(integer ?k)` or `(integer 4)`. The commit compares a number with the one
/// its cell holds through the type it is written through, so that an integer 4
/// leaves a 4.3 as it is (#1510) and retracting it takes the 4.3 out, and a
/// stored rule keeps no claim to learn the type from: `4` and `4.0` would
/// conclude a natural and a float.
fn through(written: Syntax, kind: &Type) -> Syntax {
    let kind = match kind {
        Type::Keyed { value, .. } => value,
        kind => kind,
    };
    let Some(word) = kind.word().filter(|word| super::claim::number(word)) else {
        return written;
    };
    match &written {
        Syntax::Variable(_) => super::apply(word, vec![written]),
        Syntax::Constant(constant) if constant.data_type().is_number() => {
            super::apply(word, vec![written])
        }
        _ => written,
    }
}

/// What a write of `claim` must give: a record names every member not
/// typed `(option …)`.
fn written(form: &Syntax, name: &str, value: &Syntax, claim: &Claim) -> Result<(), Error> {
    let (Type::Record(members), Syntax::Map(entries)) = (&claim.value, value) else {
        return Ok(());
    };
    let named: Vec<&str> = entries.iter().filter_map(|(key, _)| member(key)).collect();
    if let Some((missing, _)) = members
        .iter()
        .find(|(label, field)| !field.optional && !named.contains(&label.as_str()))
    {
        return Err(Error::Refused(format!(
            "{form} writes `:{name}` with no `:{missing}`, and only a member typed `(option …)` \
             may be left out"
        )));
    }
    Ok(())
}

/// `value` typed as a value of `kind` is, where `role` reads it: a
/// variable or a hole gets the type, a record its members theirs, and a
/// read of a record holds members it does not name, `... _`. A write's
/// value, and a constant, is as written, but for a number written out
/// where a float stands, which is the float nearest it ([`nearest`]).
///
/// One read whole is of the record or the listing a claim `states`, and a
/// listed member a pattern names is of its cases; a member it doesn't name is
/// held to nothing. The type found of a concept no claim is written for is not stated: it is
/// that of the definitions held so far, so a rule that said it would be
/// another rule in another order of arrival.
fn annotate(value: &Syntax, kind: &Type, states: bool, role: Role) -> Syntax {
    // A value that may be missing is typed wherever it stands: the
    // engine tells a member that may be missing by its type.
    if let Some(inner) = option(value) {
        return super::apply("option", vec![annotate(inner, kind, states, Role::Read)]);
    }
    if role != Role::Read {
        return match (value, kind) {
            (Syntax::Map(entries), Type::Record(members)) => Syntax::Map(
                entries
                    .iter()
                    .map(|(key, member_value)| {
                        let field = member(key)
                            .and_then(|name| members.iter().find(|(known, _)| known == name))
                            .map(|(_, field)| field.kind.clone())
                            .unwrap_or(Type::Any);
                        // A member is written as the field it is in is
                        // ([`declared`]).
                        let written = annotate(member_value, &field, false, role);
                        let written = match written {
                            Syntax::Variable(_) => declared(written, &field, role),
                            written => written,
                        };
                        (key.clone(), written)
                    })
                    .collect(),
            ),
            _ => nearest(value, kind),
        };
    }
    if let Some(inner) = super::wrapped(value, "distinct") {
        return super::apply("distinct", vec![annotate(inner, kind, states, role)]);
    }
    match (value, kind) {
        (Syntax::Variable(_) | Syntax::Blank, Type::Enum(_)) if states => {
            super::stated(kind, value.clone())
        }
        (Syntax::Variable(_) | Syntax::Blank, Type::Record(members))
            if states && !members.is_empty() =>
        {
            super::stated(kind, value.clone())
        }
        (Syntax::Variable(_) | Syntax::Blank, kind) => match kind.word() {
            Some(word) => super::apply(word, vec![value.clone()]),
            None => value.clone(),
        },
        (Syntax::Map(entries), Type::Record(members)) => {
            let rest = |key: &Syntax| matches!(key, Syntax::Reference(name) if name == crate::pattern::REST);
            let mut typed: Vec<(Syntax, Syntax)> = entries
                .iter()
                .map(|(key, member_value)| {
                    let field = member(key)
                        .and_then(|name| members.iter().find(|(known, _)| known == name))
                        .map(|(_, field)| field.kind.clone())
                        .unwrap_or(Type::Any);
                    match (rest(key), member_value) {
                        (true, _) => (key.clone(), member_value.clone()),
                        // A number read in a member is typed by it, as a
                        // fact's value is.
                        (false, Syntax::Constant(constant)) => {
                            let near = nearest(member_value, &field);
                            match field.word() {
                                Some(word)
                                    if super::claim::number(word)
                                        && constant.data_type().is_number() =>
                                {
                                    (key.clone(), super::apply(word, vec![near]))
                                }
                                _ => (key.clone(), near),
                            }
                        }
                        (false, _) => (key.clone(), annotate(member_value, &field, states, role)),
                    }
                })
                .collect();
            if !entries.iter().any(|(key, _)| rest(key)) {
                typed.push((
                    Syntax::Reference(crate::pattern::REST.into()),
                    Syntax::Blank,
                ));
            }
            Syntax::Map(typed)
        }
        // A number read where a number type stands is typed by it, as a
        // variable is: it finds the stored numbers that read as it, where
        // one of no type finds only the number it is (#1592).
        (Syntax::Constant(constant), kind) if constant.data_type().is_number() => {
            match kind.word() {
                Some(word) if super::claim::number(word) => {
                    super::apply(word, vec![nearest(value, kind)])
                }
                _ => nearest(value, kind),
            }
        }
        _ => nearest(value, kind),
    }
}

/// Whether `word` is a sized number type, `natural8` to `integer128`.
pub(crate) fn sized_number(word: &str) -> bool {
    crate::primitive::sized(word).1.is_some()
}

/// `value`, a number written out where a value of `kind` stands, as the
/// value of `kind` nearest it, where `kind` is `float` and the number is no
/// value of it: `9007199254740993` where a `float` stands is
/// `9007199254740992.0` (the maintainer, 2026-12-15: a literal flowing into a float type takes the nearest value of that
/// type). So what a write keeps, what a rule concludes, what a command's
/// payload derives its invocation from and what a read's pattern matches
/// are the one value of the type, however the number was written. A
/// number the type holds as written, `7` or `0.5` where a float stands,
/// is kept as written, and so is every other value: a natural or an
/// integer field holds a number exactly or refuses it
/// ([`super::claim::as_number`]).
pub(crate) fn nearest(value: &Syntax, kind: &Type) -> Syntax {
    match (value, kind.word()) {
        (Syntax::Constant(constant), Some("float")) => {
            match super::claim::as_number("float", constant) {
                Some(near) if !near.same_number(constant) => Syntax::Constant(near),
                _ => value.clone(),
            }
        }
        _ => value.clone(),
    }
}

/// The members of a concept's record, typed as `when`, the concept's
/// body resolved, types the variables each holds: what
/// the claim to declare for it would say. A variable a fact of the body reads
/// is typed by the claim the fact fits, `written` the body as written
/// ([`claimed`]), so a member of an enum is the enum, `#[:done :todo]`,
/// where the type word of its read would say `entity`.
pub(crate) fn concept_members(
    head: &Syntax,
    when: &[Premise],
    written: &[Member],
    relations: &Relations,
) -> Vec<(String, Field)> {
    // What the body's reads say first, as before; then what a read that
    // elects says of its variable, so a member only an election reads is
    // typed by the claim it elects among, where it was taken for
    // `entity` (a listed type, `keyword`). A variable read otherwise
    // keeps what that read says first, its optionality among it.
    //
    // A read of the concept itself, or of a relation nothing declares yet,
    // says by its own text whether its value may be missing: what the claim
    // says of it is what another definition gives.
    let concept = fact_parts(head).and_then(|(_, relation, _)| relation.as_label());
    let itself = |member: &Member| {
        fact_parts(&member.form)
            .and_then(|(_, relation, _)| relation.as_label())
            .is_some_and(|name| {
                relations
                    .claims(name)
                    .iter()
                    .all(|claim| claim.concept && concept == Some(name))
            })
    };
    let (own, read): (Vec<Member>, Vec<Member>) = written.iter().cloned().partition(itself);
    let elected: Vec<Member> = read.iter().filter_map(unelected).collect();
    let mut known = claimed(&read, relations, Claim::value);
    known.extend(claimed(&elected, relations, Claim::value));
    for member in own {
        let Some((Some(_), _, value)) = fact_parts(&member.form) else {
            continue;
        };
        let mut found = Vec::new();
        may_miss(&value, false, &mut found);
        known.extend(
            found
                .into_iter()
                .map(|(name, optional)| (name, Type::Any, optional)),
        );
    }
    let mut members = typed_members(head, when, known);
    members.sort_by(|(a, _), (b, _)| a.cmp(b));
    members
}

/// Each variable `value` reads, and whether it is under an `(option …)`.
fn may_miss(value: &Syntax, optional: bool, found: &mut Vec<(String, bool)>) {
    if let Some(inner) = option(value) {
        return may_miss(inner, true, found);
    }
    let value = written_type(value).map_or(value, |(_, inner)| inner);
    match value {
        Syntax::Variable(name) => found.push((name.clone(), optional)),
        Syntax::Map(entries) => {
            for (_, value) in entries {
                may_miss(value, optional, found);
            }
        }
        _ => {}
    }
}

/// The type of the value a concept's `head` concludes, which the claim
/// declared of its name is to fit: the record of its members, or, of a
/// value that is no record, `(?x :k/w ?v)`, what a member holding it
/// would be.
pub(crate) fn concept_value(
    head: &Syntax,
    when: &[Premise],
    written: &[Member],
    relations: &Relations,
) -> Type {
    let mut held = head.clone();
    if let Syntax::Application(_, operand) = &mut held
        && let Some(value) = operand.items.get_mut(1)
        && !matches!(value, Syntax::Map(_))
    {
        *value = Syntax::Map(vec![(Syntax::Reference("value".into()), value.clone())]);
        let member = concept_members(&held, when, written, relations).pop();
        return member.map_or(Type::Any, |(_, field)| field.kind);
    }
    Type::Record(concept_members(head, when, written, relations))
}

/// `member`, a fact whose value elects, `(?a :account/status* (min ?s))`,
/// with the variable in the election's place, `(?a :account/status*
/// ?s)`: a read that elects binds one of the claims the relation holds,
/// so what it binds is of the claim's type, as a bare read's is. Only the
/// value itself elects ([`super::elected_variable`]), as the read does;
/// any other member is none.
fn unelected(member: &Member) -> Option<Member> {
    let (Some((Some(_), _, value)), Syntax::Application(head, operand)) =
        (fact_parts(&member.form), &member.form)
    else {
        return None;
    };
    let inner = super::elected_variable(&value)?;
    let mut items = operand.items.clone();
    items[1] = inner.clone();
    Some(Member {
        form: Syntax::Application(
            head.clone(),
            crate::syntax::Parameters {
                items,
                terms: operand.terms.clone(),
            },
        ),
        ..member.clone()
    })
}

/// What a read of a concept binds through `definition`, one of its
/// definitions, for the warning on a write ([`Claim::read`]): the claim it
/// infers, each variable its head concludes typed by what the body binds
/// it to with the concepts it reads as they are known now. What the claim
/// says of a variable was found when its document was read, so it is not
/// asked: a definition after it may have changed it.
pub(crate) fn defined_type(definition: &super::claim::Defined, relations: &Relations) -> Type {
    let super::claim::Defined { head, when, value } = definition;
    let Some((_, _, concluded)) = fact_parts(head) else {
        return value.clone();
    };
    let types = super::view::types_read(when, relations);
    concluded_type(&concluded, value, &|name| bound_to(name, when, &types))
}

/// The type of `concluded`, a head's value or a member of it, where the
/// claim says `value`, each variable typed by `bound`.
fn concluded_type(concluded: &Syntax, value: &Type, bound: &dyn Fn(&str) -> Type) -> Type {
    match (option(concluded).unwrap_or(concluded), value) {
        (Syntax::Variable(name), _) => bound(name),
        (Syntax::Constant(constant), _) => constant_type(constant),
        (Syntax::Map(entries), Type::Record(members)) => Type::Record(
            members
                .iter()
                .map(|(name, field)| {
                    let entry = entries
                        .iter()
                        .find(|(key, _)| member(key) == Some(name.as_str()));
                    let kind = match entry {
                        Some((_, entry)) => concluded_type(entry, &field.kind, bound),
                        None => field.kind.clone(),
                    };
                    let optional = field.optional;
                    (name.clone(), Field { kind, optional })
                })
                .collect(),
        ),
        _ => value.clone(),
    }
}

/// The type `premises` bind the variable `name` to, as a rule holding them
/// would check a write of it, `types` ([`super::view::types_read`]): of several
/// types, the one that holds the rest, of several listings the cases they
/// list, and `any` where there is no such type or none is known. A list or
/// a record written out is the record of no members.
fn bound_to(
    name: &str,
    premises: &[Syntax],
    types: &std::collections::BTreeMap<String, super::view::Bound>,
) -> Type {
    if let Some(bound) = types.get(name) {
        return type_of(bound);
    }
    // What a fact is of is an entity.
    let subject = premises.iter().any(|premise| {
        fact_parts(premise)
            .is_some_and(|(subject, _, _)| subject == Some(&Syntax::Variable(name.to_string())))
    });
    match subject {
        true => Type::Word("entity".into()),
        false => Type::Any,
    }
}

/// The type of a value bound as `bound` ([`bound_to`]). One several
/// premises bind is each of what they bind it to, so what is known of any
/// is kept beside one nothing is known of.
fn type_of(bound: &super::view::Bound) -> Type {
    use super::view::Bound;
    let between = |kinds: &[Type]| {
        super::view::holding(kinds)
            .or_else(|| super::claim::listed(kinds))
            .unwrap_or(Type::Any)
    };
    match bound {
        Bound::Typed(kind) => kind.clone(),
        Bound::All(kinds) => between(kinds),
        Bound::Tied(each) => {
            let mut kinds: Vec<Type> = each.iter().map(type_of).collect();
            kinds.retain(|kind| *kind != Type::Any);
            match kinds.is_empty() {
                true => Type::Any,
                false => between(&kinds),
            }
        }
        Bound::Written(Syntax::Constant(constant)) => constant_type(constant),
        Bound::Written(written) if super::is_composite(written) => Type::Record(Vec::new()),
        Bound::Written(_) | Bound::Set | Bound::Number | Bound::Float => Type::Any,
    }
}

/// The number types the facts of `written` read each variable as, by
/// the claim each fact fits in `relations`, each type once and in the
/// order first read, `any` among them: each check that reads a hole
/// through the type the variable's other reads give it does so itself,
/// where Dialog-DB does (#1071).
pub(crate) fn number_reads(
    written: &[Member],
    relations: &Relations,
) -> std::collections::BTreeMap<String, Vec<Type>> {
    let mut reads: std::collections::BTreeMap<String, Vec<Type>> = Default::default();
    for (name, kind, _) in claimed(written, relations, Claim::value) {
        let number = match &kind {
            Type::Any => true,
            Type::Word(word) => super::claim::number(word),
            _ => false,
        };
        let held = reads.entry(name).or_default();
        if number && !held.contains(&kind) {
            held.push(kind);
        }
    }
    reads.retain(|_, kinds| !kinds.is_empty());
    reads
}

/// The variables a read of a relation claimed as `any` reads among
/// `premises` as a fact's own value, `(?p :a/any ?v)` or one already
/// written through a type, `(?p :a/any (natural8 ?v))`: holes Dialog-DB
/// reads through the type the variable's other reads give it. A hole
/// read as a record's member or a concept's field is not among them.
pub(crate) fn plain_holes(
    premises: &[Syntax],
    relations: &Relations,
) -> std::collections::BTreeSet<String> {
    premises
        .iter()
        .filter_map(|premise| {
            let (Some(subject), relation, value) = fact_parts(premise)? else {
                return None;
            };
            let name = match written_type(&value) {
                Some((_, Syntax::Variable(name))) => name.clone(),
                _ => match &value {
                    Syntax::Variable(name) => name.clone(),
                    _ => return None,
                },
            };
            relation
                .as_label()
                .and_then(|label| relations.fitting(label, subject, &value, false).ok())
                .filter(|claim| matches!(claim.value, Type::Any))
                .map(|_| name)
        })
        .collect()
}

/// The types the facts among `premises` give each variable they read, by
/// the claim each fact fits in `relations`: every type they give it, each
/// once, as a variable read by several facts holds a value of each, so
/// `any` among others adds nothing and is left out. A variable no fact
/// reads is not among them. What a view's handler sends, and what a
/// write concludes, is typed by them at check, by every type at once
/// ([`super::view::Bound::All`]).
pub(crate) fn variable_types(
    premises: &[Syntax],
    relations: &Relations,
    typed_by: fn(&Claim) -> &Type,
) -> std::collections::BTreeMap<String, Vec<Type>> {
    let written: Vec<Member> = premises
        .iter()
        .map(|premise| Member::at(premise.clone(), Vec::new()))
        .collect();
    let mut claimed_kinds: std::collections::BTreeMap<String, Vec<Type>> = Default::default();
    for (name, kind, _) in claimed(&written, relations, typed_by) {
        claimed_kinds.entry(name).or_default().push(kind);
    }
    // A choice that stands alone, `(#[:open :done] ?v)`, says which cases the
    // value is one of.
    for form in premises.iter().filter(|form| listing(form).is_some()) {
        for (name, kind) in listings(form) {
            claimed_kinds.entry(name).or_default().push(kind);
        }
    }
    claimed_kinds
        .into_iter()
        .map(|(name, kinds)| (name, met_types(kinds)))
        .collect()
}

/// The variables the facts among `premises` read as a float type, by the
/// claim each fact fits, typed by `typed_by`, each with the type.
pub(crate) fn float_reads(
    premises: &[Syntax],
    relations: &Relations,
    typed_by: fn(&Claim) -> &Type,
) -> Vec<(String, Type)> {
    let written: Vec<Member> = premises
        .iter()
        .map(|premise| Member::at(super::view::unelected(premise), Vec::new()))
        .collect();
    claimed(&written, relations, typed_by)
        .into_iter()
        .map(|(name, kind, _)| (name, kind))
        .filter(|(_, kind)| matches!(kind, Type::Word(word) if word == "float"))
        .collect()
}

/// `kinds`, what the premises binding one value give it, as the value
/// holds them: a value of each ([`held`]), the number types and those of
/// an entity kept to the narrowest ([`narrowest_numbers`],
/// [`narrowest_entities`]).
pub(crate) fn met_types(kinds: Vec<Type>) -> Vec<Type> {
    narrowest_entities(narrowest_numbers(held(kinds)))
}

/// `kinds`, the types of the reads of one value, with those of an entity
/// kept to the narrowest of them: a value a listing and a `keyword` or an
/// `entity` read is a case of the listing, and one several listings read
/// is a case each of them lists, in one order whatever order they are
/// read or written in ([`super::claim::common`]). Listings with no case in
/// common are kept as they are: no value is of both, so nothing holds
/// what is read so.
fn narrowest_entities(mut kinds: Vec<Type>) -> Vec<Type> {
    let entity = |kind: &Type| *kind == Type::Word("entity".into());
    let listings: Vec<Type> = kinds
        .iter()
        .filter(|kind| matches!(kind, Type::Enum(_)))
        .cloned()
        .collect();
    if listings.is_empty() {
        if kinds.contains(&Type::Keyword) {
            kinds.retain(|kind| !entity(kind));
        }
        return kinds;
    }
    kinds.retain(|kind| !entity(kind) && *kind != Type::Keyword);
    if listings.len() > 1
        && let Some(Type::Enum(cases)) = super::claim::common(&listings)
        && !cases.is_empty()
    {
        kinds.retain(|kind| !matches!(kind, Type::Enum(_)));
        kinds.push(Type::Enum(cases));
    }
    kinds
}

/// `kinds`, the types of the reads of one value, with the number types
/// `natural`, `integer` and `float` it is read as kept to the narrowest of
/// them: a value read as two holds what both hold (#1078), so one a
/// natural and an integer read is a natural, and one an integer and a
/// float read is an integer.
fn narrowest_numbers(mut kinds: Vec<Type>) -> Vec<Type> {
    const RANKED: [&str; 3] = ["natural", "integer", "float"];
    let rank = |kind: &Type| match kind {
        Type::Word(word) => RANKED.iter().position(|number| number == word),
        _ => None,
    };
    if let Some(narrowest) = kinds.iter().filter_map(rank).min() {
        kinds.retain(|kind| rank(kind).is_none_or(|at| at == narrowest));
    }
    kinds
}

/// The variables a read of a relation claimed as `any` reads under
/// `unless`, among `premises` (each `(unless …)` looked into) and
/// `unless` (what must not hold, given apart): holes Dialog-DB does not
/// narrow, since it narrows nothing that must not hold (#1073).
pub(crate) fn unless_holes(
    premises: &[Syntax],
    unless: &[Syntax],
    relations: &Relations,
) -> std::collections::BTreeSet<String> {
    let mut negated: Vec<Member> = unless
        .iter()
        .map(|form| Member::at(form.clone(), Vec::new()))
        .collect();
    for premise in premises {
        if premise.applies() == Some("unless")
            && let Syntax::Application(_, operand) = premise
        {
            negated.extend(
                operand
                    .items
                    .iter()
                    .map(|item| Member::at(item.clone(), Vec::new())),
            );
        }
    }
    any_reads(&negated, relations)
}

/// The variables a read of a relation claimed as `any` reads among
/// `written`: holes.
pub(crate) fn any_reads(
    written: &[Member],
    relations: &Relations,
) -> std::collections::BTreeSet<String> {
    claimed(written, relations, Claim::value)
        .into_iter()
        .filter(|(_, kind, _)| matches!(kind, Type::Any))
        .map(|(name, _, _)| name)
        .collect()
}

/// The first equality of `premises` that must hold and ties a number
/// written out to a variable that facts of claims of two number types
/// read, `any` counted as one, with the refusal of it: `(?p :a/n ?x)
/// (?p :a/f ?x) (?x = 1)`. `any` beside `float` is not counted: a number is
/// found by its value in both (#1081). A variable tied to a constant is that
/// constant in every read of it (`crate::phase::closure`), and each read
/// matches the constant as its own claim holds it, while the reads joined
/// through the variable compare in the type they share
/// (`dialog_query`'s meet of the two): the two need not agree, so the
/// form is refused at the check, not answered wrongly. Exact number
/// typing across number types is milestone 1.2's
/// (`design/notation-requirements.md`). Variables a positive `=` of two
/// variables ties are one; an equality under `unless` is a test of a
/// row, which compares through the meet as the join does, and is kept.
pub(crate) fn tied_across_number_types(
    premises: &[Syntax],
    relations: &Relations,
) -> Vec<(Syntax, Error)> {
    let numeric = |value: &Syntax| {
        matches!(
            value,
            Syntax::Constant(
                Value::UnsignedInt(_) | Value::SignedInt(_) | Value::Float(_) | Value::Decimal(_)
            )
        )
    };
    let tied: Vec<(&Syntax, &str, &Syntax)> = premises
        .iter()
        .filter_map(|premise| {
            let (left, name, right) = formula_parts(premise)?;
            (name == "=").then_some((premise, left, right))
        })
        .filter_map(|(premise, left, right)| match (left, right) {
            (Syntax::Variable(this), Syntax::Variable(_)) => Some((premise, this.as_str(), right)),
            (Syntax::Variable(this), constant) | (constant, Syntax::Variable(this))
                if numeric(constant) =>
            {
                Some((premise, this.as_str(), constant))
            }
            _ => None,
        })
        .collect();
    let written: Vec<Member> = premises
        .iter()
        .map(|premise| Member::at(premise.clone(), Vec::new()))
        .collect();
    if !tied.iter().any(|(_, _, is)| numeric(is)) {
        return Vec::new();
    }
    let kinds = number_reads(&written, relations);
    // The variables a read of a relation claimed as `any` reads: holes.
    let holes: std::collections::BTreeSet<String> = claimed(&written, relations, Claim::value)
        .into_iter()
        .filter(|(_, kind, _)| matches!(kind, Type::Any))
        .map(|(name, _, _)| name)
        .collect();
    // A hole a record's member or a concept's field reads, or `unless`
    // beside a read that must hold.
    let mut kept = unless_holes(premises, &[], relations);
    for premise in premises {
        let plain = plain_holes(std::slice::from_ref(premise), relations);
        let read = [Member::at(premise.clone(), Vec::new())];
        kept.extend(
            any_reads(&read, relations)
                .into_iter()
                .filter(|name| !plain.contains(name)),
        );
    }
    let any = Type::Any;
    // The classes the equalities of two variables tie, each by a root.
    let mut root: std::collections::BTreeMap<String, String> = Default::default();
    fn find(root: &std::collections::BTreeMap<String, String>, name: &str) -> String {
        let mut at = name.to_string();
        while let Some(up) = root.get(&at).filter(|up| **up != at) {
            at = up.clone();
        }
        at
    }
    for (_, this, is) in &tied {
        if let Syntax::Variable(is) = is {
            let (this, is) = (find(&root, this), find(&root, is));
            if this != is {
                root.insert(this, is);
            }
        }
    }
    let mut refused = Vec::new();
    for (premise, this, constant) in &tied {
        if !numeric(constant) {
            continue;
        }
        let class = find(&root, this);
        let mut read: Vec<&Type> = Vec::new();
        let mut members: Vec<&String> = kinds
            .keys()
            .filter(|name| find(&root, name) == class)
            .collect();
        members.sort();
        for name in &members {
            for kind in &kinds[*name] {
                if !read.contains(&kind) {
                    read.push(kind);
                }
            }
        }
        let in_class = |set: &std::collections::BTreeSet<String>| {
            set.iter().any(|name| find(&root, name) == class)
        };
        // A hole tied to a typed read takes that type (#1071).
        let narrowed: Vec<&Type> = match read.len() > 1 {
            true => read
                .iter()
                .copied()
                .filter(|kind| !matches!(kind, Type::Any))
                .collect(),
            false => read.clone(),
        };
        // The number must be one that type holds: `0.1` tied to a variable
        // `any` and `natural` read is no value of both.
        if let ([Type::Word(word)], Syntax::Constant(value)) = (narrowed.as_slice(), constant)
            && members.iter().any(|name| holes.contains(name.as_str()))
            && super::claim::number(word)
            && super::claim::as_number(word, value).is_none()
        {
            refused.push((
                (*premise).clone(),
                Error::Refused(format!(
                    "{premise} ties {constant} to ?{this}, which a concept of {word} reads, and \
                     {constant} is no {word}: no value is both, so the premises would match \
                     nothing. Write a number {word} holds, or read ?{this} through a concept \
                     that holds {constant}"
                )),
            ));
            continue;
        }
        // A read of `any` gives each number as it is stored (#1081), so a
        // number tied to a hole beside a `float` is found by its exact
        // value in both reads. Beside another type, or where the hole is no
        // fact's own value, the tied number is of two types.
        let float = matches!(narrowed.as_slice(), [Type::Word(word)] if word == "float");
        if in_class(&holes) && float && !in_class(&kept) {
            read = narrowed;
        } else if in_class(&holes)
            && !read.iter().any(|kind| matches!(kind, Type::Any))
            && read.iter().any(|kind| matches!(kind, Type::Word(_)))
        {
            read.push(&any);
        }
        if read.len() > 1 {
            let read: Vec<Type> = read.into_iter().cloned().collect();
            refused.push((
                (*premise).clone(),
                tie_refused(premise, &format!("?{this}"), constant, &read),
            ));
        }
    }
    refused
}

/// Each choice that stands alone among `premises`, `(#[:open :done] ?v)`, one
/// under `unless` too, with a case that what `?v` is read as does not hold: it
/// is refused as one written where the value is read ([`Type::misfit`]).
pub(crate) fn lists_what_no_read_holds(
    premises: &[Syntax],
    relations: &Relations,
) -> Vec<(Syntax, Error)> {
    let alone = |form: &Syntax| listing(form).is_some();
    let absent = |form: &Syntax| match form {
        Syntax::Application(_, operand) if form.applies() == Some("unless") => {
            operand.items.clone()
        }
        _ => Vec::new(),
    };
    let mut asked: Vec<(&Syntax, Vec<Syntax>, Vec<Syntax>)> = Vec::new();
    for premise in premises {
        let within = match alone(premise) {
            true => vec![premise.clone()],
            false => absent(premise).into_iter().filter(alone).collect(),
        };
        if !within.is_empty() {
            let beside = [premises, &absent(premise)].concat();
            let beside = beside.into_iter().filter(|form| !alone(form)).collect();
            asked.push((premise, within, beside));
        }
    }
    let mut refused = Vec::new();
    for (premise, within, beside) in asked {
        let beside: Vec<Syntax> = (beside.iter().flat_map(members_of))
            .map(|member| member.form)
            .collect();
        let types = super::view::types_written(&beside, relations);
        for form in within {
            let Some((_, Syntax::Variable(name))) = listing(&form) else {
                continue;
            };
            let kinds = match types.get(name) {
                Some(super::view::Bound::Typed(kind)) => std::slice::from_ref(kind),
                Some(super::view::Bound::All(kinds)) => kinds.as_slice(),
                _ => continue,
            };
            if let Some(why) = kinds.iter().find_map(|kind| kind.misfit(&form)) {
                refused.push((premise.clone(), Error::Refused(why)));
            }
        }
    }
    refused
}

/// The first premise of `premises` that must hold and reads one value
/// through claims of two types no value is of, with the refusal of it:
/// `(?p :a/n ?x) (?q :a/i ?x)`, or `(?p :a/n ?x) (?q :a/i ?y) (?x = ?y)`,
/// a variable read as `natural` and as `integer`. Variables a positive
/// equality of two variables ties, `(?x = ?y)` or `(== {:of ?x :is ?y})`, are one
/// value: the rule Dialog-DB runs reads them as one variable. A fact of
/// several relations is each of its relations. A value's type is what
/// every read of it holds, the meet of them ([`primitives`]), so the reads
/// it refuses are those Dialog-DB's inference refuses, here where the
/// author can act on it and named in the author's terms ([`typed_reads`]).
/// `any` takes nothing away. A fact whose value may be missing, `(?p :a/n
/// (option ?y))`, is typed as its claim reads it, as a record's member
/// that may be missing is (#1077). Beside a read that requires the value,
/// a fact that must be there or a `=` tying it, a missing value matches
/// nothing, so what the fact holds where it is there must agree with that
/// read. Reads that all may be missing and have no type in common are not
/// refused: they match where every one is missing. A sized number, a
/// `natural8` among them, reads every number, so it narrows nothing, while a natural
/// and an integer read beside it still contradict.
/// Two number types meet as the numbers both hold ([`meet_values`]):
/// `(?p :a/n ?x) (?q :a/i ?x)` matches where the integer is the natural,
/// by exact value (#1078).
/// What a formula makes and a value written out are values as a read is
/// (#1288): `([?n 1] math-sum ?x) (?p :a/t ?x)` of a text claim
/// matches nothing either. A number of any type is one here: which numbers
/// two number types share is said of claims alone.
pub(crate) fn read_as_disjoint_types(
    premises: &[Syntax],
    relations: &Relations,
) -> Vec<(Syntax, Error)> {
    fn find(root: &std::collections::BTreeMap<String, String>, name: &str) -> String {
        let mut at = name.to_string();
        while let Some(up) = root.get(&at).filter(|up| **up != at) {
            at = up.clone();
        }
        at
    }
    let mut root: std::collections::BTreeMap<String, String> = Default::default();
    for (this, is) in premises.iter().filter_map(tied_variables) {
        let (this, is) = (find(&root, this), find(&root, is));
        if this != is {
            root.insert(this, is);
        }
    }
    // The listings each value is read by, written on the read or said by the
    // concept it is read through, which no case may be in all of, and the
    // first read of it in the order the reads are written in, not the
    // premises.
    let mut listed: std::collections::BTreeMap<String, Vec<(Syntax, String, Type, usize)>> =
        Default::default();
    for (at, premise) in premises.iter().enumerate() {
        if listing(premise).is_some() {
            for (name, kind) in listings(premise) {
                let read = (premise.clone(), format!("?{name}"), kind, at);
                listed.entry(find(&root, &name)).or_default().push(read);
            }
            continue;
        }
        let members = super::read::split(premise, &Vec::new())
            .unwrap_or_else(|_| vec![Member::at(premise.clone(), Vec::new())]);
        for member in &members {
            let Some((_, _, value)) = fact_parts(&member.form) else {
                continue;
            };
            // One that may be missing matches where every read of it is.
            let said = claimed(std::slice::from_ref(member), relations, Claim::value);
            let said = said.into_iter().filter_map(|(name, kind, optional)| {
                (!optional && matches!(kind, Type::Enum(_))).then_some((name, kind))
            });
            for (name, kind) in listings(&value).into_iter().chain(said) {
                let read = (member.form.clone(), format!("?{name}"), kind, at);
                listed.entry(find(&root, &name)).or_default().push(read);
            }
        }
    }
    let places = LazyCell::new(|| Places::of(premises));
    // Each value is refused once.
    let mut refused = Vec::new();
    let mut done: std::collections::BTreeSet<String> = Default::default();
    for (value, mut reads) in listed {
        let kinds: Vec<Type> = reads.iter().map(|(_, _, kind, _)| kind.clone()).collect();
        if !matches!(super::claim::common(&kinds), Some(Type::Enum(cases)) if cases.is_empty()) {
            continue;
        }
        reads.sort_by_cached_key(|(read, name, _, _)| (places.of_premise(read), name.clone()));
        let mut said: Vec<String> = kinds
            .iter()
            .filter_map(|kind| super::claim::common(std::slice::from_ref(kind)))
            .map(|kind| kind.form().to_string())
            .collect();
        said.sort();
        said.dedup();
        if let Some((read, name, _, at)) = reads.into_iter().next() {
            refused.push((
                premises[at].clone(),
                Error::Disjoint(read.to_string(), name, said),
            ));
            done.insert(value);
        }
    }
    // A value only facts whose value may be missing read may be missing in
    // every read, also under several names an `=` ties: missing matches
    // missing, so reads of it of no common type still answer where all are
    // missing (#1077, #1094). A value some read requires is there, and each
    // read of it must hold it.
    let mut required: std::collections::BTreeSet<String> = Default::default();
    for premise in premises {
        let members = members_of(premise);
        for (name, _, optional) in typed_reads(&members, relations) {
            if !optional {
                required.insert(find(&root, &name));
            }
        }
    }
    let made = super::view::values_made(premises, relations);
    required.extend(made.iter().map(|(_, name, _)| find(&root, name)));
    // What each value may be so far, and each read of it: its variable,
    // its type word, what that type reads and the premise reading it.
    type Read = (String, String, u8, usize, bool);
    let mut met: std::collections::BTreeMap<String, (u8, Vec<Read>)> = Default::default();
    // `optional`: the fact's whole value may be missing, however the
    // option is written, `(option ?y)`, `(option (float ?y))` or
    // `(option (option ?y))`; a record's member that may be missing
    // is read as its type and joins as any read does.
    // The reads are asked in one order however the premises are written and
    // their variables named, so the refusal says the same: what a formula
    // makes or a constant is first, and each premise by its place. The later
    // of two is named first, so a read of a type is named before the constant
    // beside it.
    type Asked = (usize, Vec<(String, String, bool)>);
    let mut asked: Vec<Asked> = made
        .into_iter()
        .map(|(at, name, word)| (at, vec![(name, word, false)]))
        .collect();
    for (at, premise) in premises.iter().enumerate() {
        asked.push((at, typed_reads(&members_of(premise), relations)));
    }
    // The number type a formula makes each value of, or the greatest or the
    // least of a relation is.
    let mut numbers_said: Vec<(usize, String, String)> = premises
        .iter()
        .enumerate()
        .filter_map(|(at, premise)| {
            let (name, word) = super::view::number_made(premise)
                .map(|(name, word)| (name.to_string(), word))
                .or_else(|| number_kept(premise, relations))?;
            Some((at, name, word))
        })
        .collect();
    // Reads of one type contradict nothing, so a body with no others is not
    // put in order.
    let mut words: std::collections::BTreeMap<String, &str> = Default::default();
    let differ = asked
        .iter()
        .flat_map(|(_, reads)| reads)
        .map(|(name, word, _)| (name, word))
        .chain(numbers_said.iter().map(|(_, name, word)| (name, word)))
        .any(|(name, word)| *words.entry(find(&root, name)).or_insert(word) != word.as_str());
    if !differ {
        return refused;
    }
    asked.sort_by_cached_key(|(at, _)| {
        let premise = &premises[*at];
        (formula_parts(premise).is_none(), places.of_premise(premise))
    });
    // A value that may be missing in every read, and of no type they all
    // hold, matches where it is missing in every one and nowhere else,
    // whatever two of the reads have in common. So none of its reads is
    // refused, whichever is written first (#1077, #1535).
    let mut common: std::collections::BTreeMap<String, Option<u8>> = Default::default();
    for (name, word, _) in asked.iter().flat_map(|(_, reads)| reads) {
        if let Some(read) = primitives(word) {
            common
                .entry(find(&root, name))
                .and_modify(|kinds| *kinds = kinds.and_then(|kinds| meet_values(kinds, read)))
                .or_insert(Some(read));
        }
    }
    let missing = |value: &String| !required.contains(value) && common.get(value) == Some(&None);
    // The first of several, however they are written and named.
    numbers_said.sort_by_cached_key(|(at, name, word)| {
        (
            places.of_premise(&premises[*at]),
            word.clone(),
            name.clone(),
        )
    });
    let mut numbers: std::collections::BTreeMap<String, Read> = Default::default();
    for (at, name, word) in numbers_said {
        if let Some(read) = primitives(&word) {
            let value = find(&root, &name);
            let made = (name, word, read, at, false);
            numbers.entry(value).or_insert(made);
        }
    }
    for (at, reads) in asked {
        let premise = &premises[at];
        // The premise at a place, where it is not this one.
        let other = |there: usize| premises.get(there).filter(|_| there != at);
        for (name, word, optional) in reads {
            let value = find(&root, &name);
            if missing(&value) || done.contains(&value) {
                continue;
            }
            let Some(read) = primitives(&word) else {
                continue;
            };
            let number = numbers.get(&value);
            let (may, reads) = met
                .entry(value.clone())
                .or_insert_with(|| (read, Vec::new()));
            let Some(both) = meet_values(*may, read) else {
                // The read it contradicts: one no value of both is, or
                // else the last that narrowed what the value may be.
                let Some((first, was, _, there, _)) = reads
                    .iter()
                    .find(|(_, _, earlier, _, _)| meet_values(*earlier, read).is_none())
                    .or(reads.last())
                else {
                    continue;
                };
                let error = disjoint_refused(premise, &name, &word, first, was, other(*there));
                refused.push((premise.clone(), error));
                done.insert(value);
                continue;
            };
            // A fact whose value may be missing, read as a number type
            // another read of the value does not hold, meets it only where
            // Dialog-DB reads the fact as it reads a join of the two, which
            // it does not yet do: it reads the fact through the other read's
            // type. Refused, as before #1078 met number types.
            let crossed = |a: u8, b: u8| a & b & 0b111 == 0 && a & 0b111 != 0 && b & 0b111 != 0;
            // Tied by `=` alike: a rule's closure makes the two one
            // variable, so its reads would meet as above.
            if let Some((first, was, _, there, _)) =
                (reads.iter().chain(number)).find(|(_, _, earlier, _, earlier_optional)| {
                    (optional || *earlier_optional) && crossed(*earlier, read)
                })
            {
                let error =
                    optional_across_refused(premise, &name, &word, first, was, other(*there));
                refused.push((premise.clone(), error));
                done.insert(value);
                continue;
            }
            *may = both;
            reads.push((name, word, read, at, optional));
        }
    }
    refused
}

/// The variable `premise` binds to the greatest or the least of a relation,
/// `(?c :c/m* (max ?n))`, and the number type its claim keeps it in.
fn number_kept(premise: &Syntax, relations: &Relations) -> Option<(String, String)> {
    let (subject, relation, value) = fact_parts(premise)?;
    let Syntax::Variable(name) =
        super::wrapped(&value, "max").or_else(|| super::wrapped(&value, "min"))?
    else {
        return None;
    };
    let claim = relations.fitting(relation.as_label()?, subject?, &value, false);
    match &claim.ok()?.value {
        Type::Word(word) if super::claim::number(word) => Some((name.clone(), word.clone())),
        _ => None,
    }
}

/// Whether a fact's value as written may be missing: an `option` at any
/// depth of the wrapping around it, `(option ?y)`, `(option (float ?y))`,
/// `(option (option ?y))`. A record's member that may be missing is not
/// its fact's value.
fn may_be_missing(value: &Syntax) -> bool {
    let mut at = value;
    loop {
        if option(at).is_some() {
            return true;
        }
        match typed(at) {
            Some((_, inner)) => at = inner,
            None => return false,
        }
    }
}

/// The facts `premise` is, each a member of its own.
pub(super) fn members_of(premise: &Syntax) -> Vec<Member> {
    super::read::split(premise, &Vec::new())
        .unwrap_or_else(|_| vec![Member::at(premise.clone(), Vec::new())])
}

/// Each variable the facts of `written` read and the type word the read
/// gives it, as Dialog-DB's inference types it ([`read_as_disjoint_types`]):
/// a fact's subject is an `entity` (an equality, `(?x = ?y)`, has none); its value, or a record's member, the
/// claim's type for it, a keyword the entity it names; and a value wrapped
/// in a type, `(natural ?x)`, that type as well. A record's
/// member that may be missing is read as its type, which a value it holds
/// is, and so is a fact whose whole value may be missing, `(?p :a/i
/// (option ?y))`, which the compile types as Dialog-DB reads it (#1077).
pub(super) fn typed_reads(
    written: &[Member],
    relations: &Relations,
) -> Vec<(String, String, bool)> {
    fn word(kind: &Type) -> Option<String> {
        match kind {
            Type::Word(word) => Some(word.clone()),
            Type::Keyword | Type::Enum(_) => Some("entity".into()),
            _ => None,
        }
    }
    fn bind(value: &Syntax, kind: &Type, known: &mut Vec<(String, String)>) {
        if let Some(inner) = option(value) {
            return bind(inner, kind, known);
        }
        if let Some((word, inner)) = typed(value) {
            if let Syntax::Variable(name) = inner {
                known.push((name.clone(), word.to_string()));
            }
            return bind(inner, kind, known);
        }
        if let Some((_, inner)) = written_type(value) {
            return bind(inner, kind, known);
        }
        match (value, kind) {
            (Syntax::Variable(name), kind) => {
                if let Some(word) = word(kind) {
                    known.push((name.clone(), word));
                }
            }
            (Syntax::Map(entries), Type::Record(fields)) => {
                for (key, value) in entries {
                    let field =
                        member(key).and_then(|name| fields.iter().find(|(field, _)| field == name));
                    if let Some((_, field)) = field {
                        bind(value, &field.kind, known);
                    }
                }
            }
            (Syntax::Map(entries), Type::Keyed { key, value: kind }) => {
                if let [(at, value)] = entries.as_slice() {
                    // A key declared `keyword` may be said by one, `(?k = :p)`,
                    // which finds the entry its text names.
                    if key != "keyword" {
                        bind(at, &Type::key_read(), known);
                    }
                    bind(value, kind, known);
                }
            }
            _ => {}
        }
    }
    let mut known: Vec<(String, String, bool)> = Vec::new();
    for member in written {
        let Some((Some(subject), relation, value)) = fact_parts(&member.form) else {
            continue;
        };
        if let (Syntax::Variable(name), Some(_)) = (subject, relation.as_label()) {
            known.push((name.clone(), "entity".to_string(), false));
        }
        let Some(claim) = relation
            .as_label()
            .and_then(|name| relations.fitting(name, subject, &value, false).ok())
        else {
            continue;
        };
        let mut bound = Vec::new();
        bind(&value, &claim.value, &mut bound);
        // A fact whose whole value may be missing reads its value only
        // where it is there ([`read_as_disjoint_types`]).
        let optional = may_be_missing(&value);
        known.extend(bound.into_iter().map(|(name, word)| (name, word, optional)));
    }
    known
}

/// Whether `premises`, one premise of `unless` each of `members` is a
/// part of, may be one fact that must not hold: reads of one entity,
/// none gathering its claims, and none that rules another out. Two values
/// of a relation that holds one never hold together, so such an `unless`
/// would leave nothing out, and is refused as one that can never match is
/// (#1171).
pub(crate) fn held_together(members: &[Member], premises: &[Premise]) -> Result<(), Refusal> {
    let [_, _, ..] = premises else {
        return Ok(());
    };
    let mut facts: Vec<&Fact> = Vec::new();
    for (member, premise) in members.iter().zip(premises) {
        let fact = match premise {
            Premise::Fact(fact)
                if super::wrapped(&fact.is, "distinct").is_none()
                    && facts.first().is_none_or(|first| first.of == fact.of) =>
            {
                fact
            }
            _ => {
                return Err((
                    member.written(&[]),
                    Error::Unsupported(format!(
                        "{} beside another relation in one premise of `unless`: what must not \
                         hold together is one fact of several relations, `(unless (?t :todo/done \
                         true :todo/hidden true))`, each read with a value of its own. Conclude \
                         what holds together by a rule of its own, and write that under `unless`",
                        member.form
                    )),
                ));
            }
        };
        let apart = facts.iter().find(|other| {
            other.the == fact.the
                && other.layer == fact.layer
                && fact.selector == Selector::One
                && never_both(&other.is, &fact.is)
        });
        if let Some(other) = apart {
            // The two are named in one order, whichever is written first.
            let mut values = [&other.is, &fact.is].map(|is| written_out(is).1.to_string());
            values.sort();
            let [one, two] = values;
            return Err((
                member.written(&[]),
                Error::Refused(format!(
                    "{one} and {two} are both read of one relation in one premise of `unless`, and it \
                     holds one value a subject: they never hold together, so the `unless` leaves \
                     nothing out. Two of them, `(unless A) (unless B)`, leave out where either holds"
                )),
            ));
        }
        facts.push(fact);
    }
    Ok(())
}

/// Whether no one value is read as `one` and as `two`, each written out. Two
/// claims of one relation may read one stored number as two, `5.5` as 5 where
/// they read an integer, so only values read as one type are told apart.
fn never_both(one: &Syntax, two: &Syntax) -> bool {
    match (written_out(one), written_out(two)) {
        ((one_word, Syntax::Constant(one)), (two_word, Syntax::Constant(two))) => {
            one_word == two_word && !same_value(one, two)
        }
        _ => false,
    }
}

/// `is` without the type its claim reads a number as
/// ([`typed_number`](super::typed_number)), and the word of that type.
fn written_out(is: &Syntax) -> (Option<&str>, &Syntax) {
    match super::typed_number(is) {
        Some((word, number)) => (Some(word), number),
        None => (None, is),
    }
}

/// Whether `one` and `two` are one value, a number whatever type it is
/// written in.
fn same_value(one: &Value, two: &Value) -> bool {
    super::closure::one_number(one, two).unwrap_or(one == two)
}

/// The first positive `=` tying a variable, directly or through other
/// variables it is tied to, to a number that a number type it is read as
/// does not hold: `(?p :a/i ?x) (?x = 3.5)`, or a negative tied to a
/// natural, or a number past a sized type's range. A rule and a select keep
/// a tie to a number a read reads (`closed_definition`, `closed_select`), so
/// it is refused here, never answered through the read's type (#1078). A read
/// under `unless` is asked by [`tied_to_what_no_unless_holds`].
pub(crate) fn tied_to_what_its_read_cannot_hold(
    premises: &[Syntax],
    relations: &Relations,
) -> Vec<(Syntax, Error)> {
    let number = |value: &Syntax| match value {
        Syntax::Constant(
            value @ (Value::UnsignedInt(_)
            | Value::SignedInt(_)
            | Value::Float(_)
            | Value::Decimal(_)),
        ) => Some(value.clone()),
        _ => None,
    };
    let pinned: Vec<(&Syntax, &str, &Syntax, Value)> = premises
        .iter()
        .filter_map(|premise| {
            let (left, name, right) = formula_parts(premise)?;
            if name != "=" {
                return None;
            }
            match (left, right) {
                (Syntax::Variable(this), constant) | (constant, Syntax::Variable(this)) => {
                    number(constant).map(|value| (premise, this.as_str(), constant, value))
                }
                _ => None,
            }
        })
        .collect();
    if pinned.is_empty() {
        return Vec::new();
    }
    let ties: Vec<(&str, &str)> = premises.iter().filter_map(tied_variables).collect();
    let written: Vec<Member> = premises
        .iter()
        .map(|premise| Member::at(premise.clone(), Vec::new()))
        .collect();
    let reads = typed_reads(&written, relations);
    let places = LazyCell::new(|| Places::of(premises));
    let mut refused = Vec::new();
    for (premise, variable, constant, value) in pinned {
        // The variables tied to `variable`.
        let mut class: Vec<&str> = vec![variable];
        let mut grown = true;
        while grown {
            grown = false;
            for (this, is) in &ties {
                for (from, to) in [(this, is), (is, this)] {
                    if class.contains(from) && !class.contains(to) {
                        class.push(to);
                        grown = true;
                    }
                }
            }
        }
        // Of several such reads, one of the variable itself is said before
        // one of a variable tied to it, and then by the type.
        let misread = reads
            .iter()
            .filter(|(name, word, _)| {
                class.contains(&name.as_str())
                    && super::claim::number(word)
                    && super::claim::as_number(word, &value).is_none()
            })
            .min_by_key(|(name, word, _)| (name != variable, word, places.of_variable(name)));
        if let Some((name, word, _)) = misread {
            let tied = match name == variable {
                true => String::new(),
                false => format!(", which ?{variable} is tied to,"),
            };
            refused.push((
                premise.clone(),
                Error::Refused(format!(
                    "{premise} ties ?{variable} to `{constant}`, and ?{name}{tied} is read as \
                     {word}: `{constant}` is no {word}, so the body holds of nothing"
                )),
            ));
        }
    }
    refused
}

/// Each positive `=` among `premises` that ties a variable, directly or
/// through others, to a constant that a read under `unless` of it cannot
/// hold: `(unless (?p :a/i ?x)) (?x = 3.5)`. The `unless` never matches and
/// leaves nothing out, which its author does not mean: it is refused as
/// `(unless (?p :a/i 3.5))` is, whatever else reads the variable (the
/// maintainer, 2026-12-22, on #1171). Two of them over one constant are two
/// problems, both said. What a peer wrote so runs.
pub(crate) fn tied_to_what_no_unless_holds(
    premises: &[Syntax],
    relations: &Relations,
) -> Vec<(Syntax, Error)> {
    let mut negated: Vec<Member> = Vec::new();
    for premise in premises.iter().filter(|it| it.applies() == Some("unless")) {
        let items = premise.operand().map(|operand| operand.items.as_slice());
        for item in items.unwrap_or_default() {
            negated.extend(members_of(item));
        }
    }
    if negated.is_empty() {
        return Vec::new();
    }
    let root = super::view::tied_classes(premises);
    let class = |name: &str| super::view::class_of(&root, name);
    let mut refused: Vec<(Syntax, Error)> = Vec::new();
    for premise in premises {
        let Some((this, constant)) = (match formula_parts(premise) {
            Some((Syntax::Variable(this), "=", constant @ Syntax::Constant(_)))
            | Some((constant @ Syntax::Constant(_), "=", Syntax::Variable(this))) => {
                Some((this, constant))
            }
            _ => None,
        }) else {
            continue;
        };
        let held = class(this);
        // Said by the relation and the constant: a closure may have renamed
        // the variables, by the order they are tied in.
        let misread = negated.iter().filter_map(|read| {
            let (Some(subject), relation, value) = fact_parts(&read.form)? else {
                return None;
            };
            let name = relation.as_label()?;
            let entity = matches!(constant, Syntax::Constant(Value::Entity(_)));
            if !entity && matches!(subject, Syntax::Variable(of) if class(of) == held) {
                return Some(format!(
                    "`{constant}` is tied to what `:{name}` is read of under `unless`, and \
                     `{constant}` is no entity: the read would leave nothing out"
                ));
            }
            let claim = relations.fitting(name, subject, &value, false).ok()?;
            let mut names = Vec::new();
            value.variables(&mut names);
            names.retain(|name| class(name) == held);
            if names.is_empty() {
                return None;
            }
            // The claim, and each type written on the variable, `(natural
            // ?k)`, is asked of the constant alone, which stands for every
            // variable tied to it: `{:a ?k :b ?j}` holds two.
            let mut types = Vec::new();
            let bare = untyped(&value, &mut types);
            types.retain(|(name, _)| class(name) == held);
            types.sort_by_cached_key(|(_, kind)| kind.form().to_string());
            let bare = names.iter().fold(bare, |bare, name| {
                super::compile::substitute(&bare, name, constant)
            });
            // A key no entry has: a form that keeps the equality keeps the
            // entry's variable too, so nothing before this has asked it.
            let misfit = keyed_by_no_key(&claim.value, &bare)
                .or_else(|| claim.value.misfit(&bare))
                .or_else(|| {
                    let mut types = types.iter();
                    types.find_map(|(_, kind)| kind.misfit(constant))
                })?;
            Some(format!(
                "`{constant}` is tied to what `:{name}` reads under `unless`, and {misfit}: the \
                 read would leave nothing out"
            ))
        });
        // Each is said, as a form its closure writes the constant into says
        // each, in the order of their words.
        let misread: std::collections::BTreeSet<String> = misread.collect();
        for why in misread {
            refused.push((premise.clone(), Error::Refused(why)));
        }
    }
    refused
}

/// Why a key written for an entry of a keyed collection is none.
enum Unkeyed {
    /// A sequence's key is a position: text, and no keyword.
    Position,
    /// A dictionary's key is text or a keyword.
    Name,
}

/// Why `key` keys no entry of `kind`, a keyed collection; none for a key an
/// entry may have, and for a variable or a blank. A keyword written as a
/// map's key reads as a name, `{:todo/create …}`.
fn unkeyed(kind: &Type, key: &Syntax) -> Option<Unkeyed> {
    match key {
        Syntax::Variable(_) | Syntax::Blank | Syntax::Constant(Value::String(_)) => None,
        _ if kind.positional() => Some(Unkeyed::Position),
        Syntax::Reference(_) => None,
        _ if key.as_label().is_some() => None,
        _ => Some(Unkeyed::Name),
    }
}

/// Why the one entry that `value` names of `kind`, a keyed collection, is
/// keyed by what is no key; none for any other value.
fn keyed_by_no_key(kind: &Type, value: &Syntax) -> Option<String> {
    let (Type::Keyed { .. }, Syntax::Map(entries)) = (kind, value) else {
        return None;
    };
    let [(key, _)] = entries.as_slice() else {
        return None;
    };
    Some(match unkeyed(kind, key)? {
        Unkeyed::Position => format!("`{key}` is no position"),
        Unkeyed::Name => format!("`{key}` is no key: a key is text or a keyword"),
    })
}

/// `value` with each type written on a variable left out, `?k` for
/// `(natural ?k)` or `(#[:a :b] ?k)`, wherever in it, each put into `types`
/// by its variable.
fn untyped(value: &Syntax, types: &mut Vec<(String, Type)>) -> Syntax {
    if let Some((word, variable @ Syntax::Variable(name))) = written_type(value) {
        let kind = match (super::stating(value), word) {
            (Some((said, _)), _) => said,
            (None, "keyword") => Type::Keyword,
            (None, "any") => Type::Any,
            (None, word) => Type::Word(word.to_string()),
        };
        types.push((name.clone(), kind));
        return variable.clone();
    }
    match value {
        Syntax::Application(operator, operand) => {
            let mut operand = operand.clone();
            for part in operand.items.iter_mut().chain(operand.terms.values_mut()) {
                *part = untyped(part, types);
            }
            Syntax::Application(operator.clone(), operand)
        }
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, held)| (key.clone(), untyped(held, types)))
                .collect(),
        ),
        Syntax::Tuple(items) => {
            Syntax::Tuple(items.iter().map(|item| untyped(item, types)).collect())
        }
        other => other.clone(),
    }
}

/// The two variables a positive equality of `premise` ties, `(?x = ?y)`
/// or `(== {:of ?x :is ?y})`; none for any other premise.
fn tied_variables(premise: &Syntax) -> Option<(&str, &str)> {
    match formula_parts(premise) {
        Some((Syntax::Variable(this), "=" | "==", Syntax::Variable(is))) => Some((this, is)),
        Some(_) => None,
        None => match premise {
            Syntax::Application(operator, operand) if matches!(&**operator, Syntax::Reference(word) if word == "==") => {
                match (operand.items.as_slice(), operand.terms.get("is")) {
                    ([Syntax::Variable(this)], Some(Syntax::Variable(is)))
                        if operand.terms.len() == 1 =>
                    {
                        Some((this, is))
                    }
                    _ => None,
                }
            }
            _ => None,
        },
    }
}

/// The kinds of value a claim of the type `word` reads, one bit each, as
/// Dialog-DB's inference holds them: `natural`, `integer`, `float`,
/// `text`, `boolean`, `entity`, `symbol` and `bytes` each its own, and a
/// sized number (`natural8`) every number, which it reads through its size.
/// `None` for a type word whose reads are not one
/// of these, which takes nothing away ([`read_as_disjoint_types`]).
fn primitives(word: &str) -> Option<u8> {
    const NUMBERS: u8 = 0b111;
    if sized_number(word) {
        return Some(NUMBERS);
    }
    Some(match word {
        super::view::NUMBER => NUMBERS,
        "natural" => 0b1,
        "integer" => 0b10,
        "float" => 0b100,
        "text" => 0b1000,
        "boolean" => 0b1_0000,
        "entity" => 0b10_0000,
        "symbol" => 0b100_0000,
        "bytes" => 0b1000_0000,
        _ => return None,
    })
}

/// Whether a claim of the type `word` reads one kind of value and no number
/// is of it: `text`, or an `entity`, and not `integer`, nor `any`.
pub(super) fn holds_no_number(word: &str) -> bool {
    primitives(word).is_some_and(|kinds| meet_values(kinds, 0b111).is_none())
}

/// The kinds of value both `a` and `b` hold ([`primitives`]), where a number
/// type is the set of numbers it holds: a natural is an integer and a whole
/// float is an integer, so a natural and an integer meet at the naturals,
/// and a float and a whole number at the whole number (the maintainer,
/// 2026-12-18; #1078). Dialog-DB's inference meets them alike
/// (`Primitive::meet_values`). `None` where no value is of both.
fn meet_values(a: u8, b: u8) -> Option<u8> {
    const NUMBERS: u8 = 0b111;
    let (left, right) = (a & NUMBERS, b & NUMBERS);
    let mut both = a & b;
    if left != 0 && right != 0 && left & right == 0 {
        // Narrowest first: a number type of one side is in the meet when
        // the other side holds it or a wider type.
        for rank in 0..3 {
            let bit = 1 << rank;
            let other = if left & bit != 0 {
                right
            } else if right & bit != 0 {
                left
            } else {
                continue;
            };
            if other >> rank != 0 {
                both |= bit;
            }
        }
    }
    (both != 0).then_some(both)
}

/// `premise` with a `_` where its author wrote one: what a select asks for
/// first has its blanks named, so that a row can say what they are.
///
/// The read of what a gather gives is `(?n = (max …))`, whose relation no
/// author names.
fn blanks(premise: &Syntax) -> Syntax {
    if let Some(gather) = super::fold::told_of(premise) {
        return gather;
    }
    let mut names = Vec::new();
    premise.variables(&mut names);
    let named = names
        .into_iter()
        .filter(|name| crate::syntax::unwritten(name))
        .map(|name| (name, Syntax::Blank))
        .collect();
    crate::pattern::replaced(premise, &named)
}

/// What two reads of one value say of it, each by its premise, for
/// [`disjoint_refused`] and [`optional_across_refused`].
fn two_reads(
    premise: &Syntax,
    this: &str,
    word: &str,
    first: &str,
    was: &str,
    other: Option<&Syntax>,
) -> String {
    let (premise, other) = (blanks(premise), other.map(blanks));
    match (this == first, other) {
        (true, Some(other)) => {
            format!("{premise} reads ?{this} as {word}, and {other} reads it as {was}")
        }
        (true, None) => format!("{premise} reads ?{this} as {word} and as {was}"),
        (false, Some(other)) => format!(
            "{premise} reads ?{this} as {word}, and {other} reads ?{first}, which `=` ties to \
             it, as {was}"
        ),
        (false, None) => format!(
            "{premise} reads ?{this} as {word}, and ?{first}, which `=` ties to it, as {was}"
        ),
    }
}

/// The refusal of `premise`, which reads `?this` as `word` where `?first` is
/// read as `was`, another number type, and one of the two reads is of a
/// fact whose value may be missing (`(option …)`), with `other` as in
/// [`disjoint_refused`]: Dialog-DB reads such a fact through the type of
/// the read beside it, a stored `4.3` as the natural `4`, so it would match
/// where the two are not one number.
fn optional_across_refused(
    premise: &Syntax,
    this: &str,
    word: &str,
    first: &str,
    was: &str,
    other: Option<&Syntax>,
) -> Error {
    let read = two_reads(premise, this, word, first, was, other);
    Error::Unsupported(format!(
        "{read}, one of them a fact that may be missing: a value read through a fact that may \
         be missing and through a concept of another number type is not matched by its exact \
         value yet (#1078); read it through concepts of one number type"
    ))
}

/// The refusal of `premise`, which reads `?this` as `word` where `?first`,
/// the same variable or one a `=` ties to it, is read as `was`, a type no
/// value is of as well, by `other`, or by `premise` itself where that is
/// `None` ([`read_as_disjoint_types`]).
fn disjoint_refused(
    premise: &Syntax,
    this: &str,
    word: &str,
    first: &str,
    was: &str,
    other: Option<&Syntax>,
) -> Error {
    let read = two_reads(premise, this, word, first, was, other);
    Error::Refused(format!(
        "{read}: no value is both, so the premises would match nothing"
    ))
}

/// The refusal of `premise`, which ties the number `constant` to `this`,
/// a variable or a concept's member that facts of claims of the number
/// types `read` read ([`tied_across_number_types`]).
fn tie_refused(premise: &Syntax, this: &str, constant: &Syntax, read: &[Type]) -> Error {
    let mut types: Vec<String> = read.iter().map(|kind| kind.form().to_string()).collect();
    types.sort();
    Error::Unsupported(format!(
        "{premise} ties a number written out to {this}, which facts of concepts of two number \
         types read ({}): each read would match {constant} as its own concept holds it, while \
         the reads joined through {this} compare in the type they share, so the two need not \
         agree, and a value read as two number types is not compared with a number written \
         out in milestone 1",
        types.join(", ")
    ))
}

/// The types `kinds`, what the claims of the facts reading one variable
/// give it, as the variable holds them: each once, and `any` among others
/// left out, since it adds nothing.
pub(crate) fn held(kinds: impl IntoIterator<Item = Type>) -> Vec<Type> {
    let mut held: Vec<Type> = Vec::new();
    for kind in kinds {
        if !held.contains(&kind) {
            held.push(kind);
        }
    }
    if held.len() > 1 {
        held.retain(|kind| !matches!(kind, Type::Any));
    }
    held
}

/// The type each variable the facts of `written` read holds, by the
/// claim each fact fits in `relations`: a variable a fact's value is,
/// the claim's value; one a record's member is, the member's. A fact
/// that fits no one claim types nothing.
fn claimed(
    written: &[Member],
    relations: &Relations,
    typed_by: fn(&Claim) -> &Type,
) -> Vec<(String, Type, bool)> {
    fn bind(value: &Syntax, kind: &Type, optional: bool, known: &mut Vec<(String, Type, bool)>) {
        if let Some(inner) = option(value) {
            return bind(inner, kind, true, known);
        }
        // One read as a listing is one of its cases, and one read as a record
        // is one, whatever the claim it is read by holds.
        if let Some((said, inner)) = super::stating(value) {
            let said = match listing(value) {
                Some((cases, _)) => Type::Enum(super::claim::Cases::read(&cases, kind)),
                None => said,
            };
            return bind(inner, &said, optional, known);
        }
        if let Some((_, inner)) = written_type(value) {
            // Where the claim gives no type, the one written is it, and
            // `any` is none. A keyword is one to what it is written into.
            let word = match written_type(value) {
                Some(("keyword", _)) => Some(Type::Keyword),
                _ => typed(value).map(|(word, _)| Type::Word(word.into())),
            };
            return match (kind, word) {
                (Type::Any, Some(word)) => bind(inner, &word, optional, known),
                (kind, _) => bind(inner, kind, optional, known),
            };
        }
        match (value, kind) {
            (Syntax::Variable(name), kind) => known.push((name.clone(), kind.clone(), optional)),
            (Syntax::Map(entries), Type::Record(fields)) => {
                for (key, value) in entries {
                    let field =
                        member(key).and_then(|name| fields.iter().find(|(field, _)| field == name));
                    if let Some((_, field)) = field {
                        bind(value, &field.kind, optional || field.optional, known);
                    }
                }
            }
            // An entry of a keyed collection, `{?k ?b}`: its key is a text,
            // whatever the collection says of its keys.
            (Syntax::Map(entries), Type::Keyed { value: kind, .. }) => {
                if let [(at, value)] = entries.as_slice() {
                    bind(at, &Type::key_read(), optional, known);
                    bind(value, kind, optional, known);
                }
            }
            // A member of a value of no type said is of the type written on
            // it, `{:m (natural8 ?v)}`; one with none written is of none.
            (Syntax::Map(entries), Type::Any) => {
                for (_, value) in entries {
                    let written = option(value).unwrap_or(value);
                    if typed(written).is_some() || matches!(written, Syntax::Map(_)) {
                        bind(value, kind, optional, known);
                    }
                }
            }
            _ => {}
        }
    }
    let mut known = Vec::new();
    for member in written {
        let Some((Some(_), relation, value)) = fact_parts(&member.form) else {
            continue;
        };
        let Some(claim) = relation
            .as_label()
            .and_then(|name| relations.fits(name, &value))
        else {
            continue;
        };
        bind(&value, typed_by(claim), false, &mut known);
    }
    known
}

/// The types the reads `known` give `variable`, met ([`met_types`]).
fn read_as(variable: &str, known: &[(String, Type, bool)]) -> Vec<Type> {
    met_types(
        known
            .iter()
            .filter(|(name, _, _)| name == variable)
            .map(|(_, kind, _)| kind.clone())
            .collect(),
    )
}

/// The refusal of the first member, by name, of the record `head`
/// concludes that facts of `written`, a concept's body, read by listings
/// with no case in common, [`Error::Disjoint`]: no value is a case of each,
/// so the concept would hold nothing.
pub(crate) fn disjoint_member(
    head: &Syntax,
    written: &[Member],
    relations: &Relations,
) -> Option<Error> {
    let known = claimed(written, relations, Claim::value);
    let Some((_, _, Syntax::Map(entries))) = fact_parts(head) else {
        return None;
    };
    let mut found: Vec<(String, Vec<String>)> = entries
        .iter()
        .filter_map(|(key, value)| {
            let Syntax::Variable(variable) = option(value).unwrap_or(value) else {
                return None;
            };
            let mut listings: Vec<String> = read_as(variable, &known)
                .iter()
                .filter(|kind| matches!(kind, Type::Enum(_)))
                .filter_map(|kind| super::claim::common(std::slice::from_ref(kind)))
                .map(|kind| kind.form().to_string())
                .collect();
            listings.sort();
            (listings.len() > 1)
                .then(|| (format!(":{}", member(key).unwrap_or_default()), listings))
        })
        .collect();
    found.sort();
    let (name, listings) = found.into_iter().next()?;
    Some(Error::Disjoint(head.to_string(), name, listings))
}

/// The members of a concept's record, in the order its head writes them,
/// `known` the types the claims its body fits say.
fn typed_members(
    head: &Syntax,
    when: &[Premise],
    known: Vec<(String, Type, bool)>,
) -> Vec<(String, Field)> {
    let claimed = known;
    let mut known = Vec::new();
    fn learn(value: &Syntax, optional: bool, known: &mut Vec<(String, Type, bool)>) {
        if let Some(inner) = option(value) {
            return learn(inner, true, known);
        }
        if let Some((said, Syntax::Variable(name))) = super::stating(value) {
            known.push((name.clone(), said, optional));
        } else if let Some((word, Syntax::Variable(name))) = typed(value) {
            known.push((name.clone(), Type::Word(word.to_string()), optional));
        }
        if let Syntax::Map(entries) = value {
            for (_, member_value) in entries {
                learn(member_value, optional, known);
            }
        }
    }
    for premise in when {
        if let Premise::Fact(fact) = premise {
            learn(&fact.is, false, &mut known);
            if let Syntax::Variable(name) = &fact.of {
                known.push((name.clone(), Type::Word("entity".into()), false));
            }
        }
    }
    let Some((_, _, Syntax::Map(entries))) = fact_parts(head) else {
        return Vec::new();
    };
    entries
        .iter()
        .filter_map(|(key, value)| {
            let name = member(key)?;
            let (variable, optional) = match option(value) {
                Some(Syntax::Variable(variable)) => (Some(variable), true),
                _ => match value {
                    Syntax::Variable(variable) => (Some(variable), false),
                    _ => (None, false),
                },
            };
            // A member carries every type the body's claims give its
            // variable, as a variable read by several claims holds a value
            // of each ([`variable_types`]): the one of them that holds
            // every other, `float` of a `float` and an `any` read, so a
            // write of the member is checked against each. Of the number
            // types, the narrowest: a natural and an integer read meet at
            // the naturals (#1078). Of listings, the cases each of them
            // lists, sorted, so a member is of one type whatever order the
            // premises and the cases are in ([`met_types`]). Types none of
            // which holds the rest are said by the first of their written
            // forms, whatever order they are read in: listings with no case
            // in common ([`disjoint_member`]), or two records of the same
            // members.
            // What the resolved premises say is asked where no claim gives a
            // type, as they spell a listing or a keyword `entity`. It is
            // missing only where every read of it lets it be (#1077).
            let found = variable.and_then(|variable| {
                let of = |known: &[(String, Type, bool)]| {
                    let kinds = read_as(variable, known);
                    super::view::holding(&kinds)
                        .or_else(|| kinds.into_iter().min_by_key(|kind| kind.form().to_string()))
                        .map(|kind| {
                            super::claim::common(std::slice::from_ref(&kind)).unwrap_or(kind)
                        })
                };
                let kind = match (of(&claimed), of(&known)) {
                    (Some(Type::Any) | None, Some(learned)) => learned,
                    (Some(kind), _) => kind,
                    (None, None) => return None,
                };
                let optional = claimed
                    .iter()
                    .chain(&known)
                    .filter(|(name, _, _)| name == variable)
                    .all(|(_, _, optional)| *optional);
                Some((kind, optional))
            });
            let (kind, bound_optional) = match (found, value) {
                (Some(found), _) => found,
                (None, Syntax::Constant(constant)) => (constant_type(constant), false),
                (None, _) => (Type::Any, false),
            };
            Some((
                name.to_string(),
                Field {
                    kind,
                    optional: optional || bound_optional,
                },
            ))
        })
        .collect()
}

/// The type a constant carries.
pub(crate) fn constant_type(constant: &Value) -> Type {
    match constant {
        Value::String(_) => Type::Word("text".into()),
        Value::Boolean(_) => Type::Word("boolean".into()),
        Value::Entity(_) => Type::Word("entity".into()),
        Value::UnsignedInt(_) => Type::Word("natural".into()),
        Value::SignedInt(_) => Type::Word("integer".into()),
        Value::Float(_) | Value::Decimal(_) => Type::Word("float".into()),
        Value::Symbol(_) => Type::Word("symbol".into()),
        Value::Bytes(_) => Type::Word("bytes".into()),
        _ => Type::Any,
    }
}

/// Resolve the facts of a body that is asked, a `select`'s: each
/// relation of a fact read.
pub(crate) fn body(member: &Member, relations: &Relations) -> Result<Fact, Refusal> {
    let (fact, _) = fact(member, relations, Role::Read)?;
    placed(&fact, member)?;
    Ok(fact)
}
