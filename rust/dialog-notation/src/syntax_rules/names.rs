//! What a name in a template means: the relation its author's claim says,
//! wherever the macro is used.
//!
//! ```clj
//! ; one author
//! (concept :app/greeting :the demo.app/greeting :as text)
//! (rule (deduce (?form :syntax-expansion* `(assert (?who :app/greeting ?text))))
//!   (?form :syntax-form `(app/greet ?who ?text)))
//! ; another, in another document
//! (concept :app/greeting :the other.app/salute :as text)
//! (app/greet person:ada "Hello") ; writes :demo.app/greeting
//! ```
//!
//! A template does not say which keyword is a relation and which is data, so
//! nothing is put in a name's place where the rule is stored. The rule keeps
//! the claims of the names its templates write beside them, under `:names`
//! ([`of_author`], [`dialog_query::definition::Names`]). Where the rule is
//! evaluated each such name is marked with what it means, `:app/greeting<…>`
//! ([`Meanings::mark`]): the hash of its claims, so two rules that mean one
//! relation make one form. Once a form is made of core forms alone, a mark
//! that stands where a relation does is one the compiler resolves by the
//! claims it is of, and any other is taken off
//! ([`Meanings::placed`]).
//!
//! A mark is part of the name while rules are evaluated. A pattern that says a
//! name, `` `(app/set ?who :app/greeting ?text) ``, says it without one, so
//! the names some pattern says are unmarked in the form a round asks about,
//! and marked again in what the round makes of it ([`Marked`]).
//!
//! A template that names a relation its author does not claim is refused where
//! the rule is written ([`unclaimed`]), as far as the template says that the
//! name is a relation. Any other name with no claim of the author's means what
//! the document that uses the macro says, and so does a name the form gives. A name a
//! view defines is claimed by no one: it is read by its name, in every
//! document.

use std::collections::{BTreeMap, BTreeSet};

use base58::ToBase58;
use dialog_corpus::{Composite, CompositeKind, Relation, Value};
use dialog_query::definition::{Claimed, Names};

use super::lower::Read;
use crate::Error;
use crate::claimed::{cases_held, cases_of, unranked};
use crate::pattern::optional::of_syntax;
use crate::phase::claim::{Cardinality, Claim, Field, Relations, Type, attribute_shape};
use crate::phase::view::HTML;
use crate::phase::{self, core::Core};
use crate::primitive::{QUASIQUOTE, QUOTE};
use crate::syntax::{ASK, Parameters, QUERY, Said, Syntax, WHILE};

/// The key a rule says its names under.
pub(super) const NAMES: &str = "names";

/// How much of a hash marks a name: 22 characters of base58 are 128 bits.
const MARK: usize = 22;

/// The mark of a name a template writes that no claim of its author's
/// declares, where some pattern says the name: it means what the document
/// says, whatever the form's own name of the same spelling does.
const HERE: &str = "";

/// `name` without `!`, as a claim of it is written, and the `!`.
fn unsent(name: &str) -> (&str, &str) {
    match name.strip_suffix('!') {
        Some(claimed) => (claimed, "!"),
        None => (name, ""),
    }
}

/// `name` with no star, and the star.
fn unstarred(name: &str) -> (&str, &str) {
    match name.strip_suffix('*') {
        Some(bare) => (bare, "*"),
        None => (name, ""),
    }
}

/// `name`, `app/tag*!`, marked: `app/tag<mark>*!`.
fn marked(name: &str, mark: &str) -> String {
    let (claimed, sent) = unsent(name);
    let (bare, star) = unstarred(claimed);
    format!("{bare}<{mark}>{star}{sent}")
}

/// The name [`marked`] made `name` of, and the mark.
fn unmarked(name: &str) -> Option<(String, &str)> {
    let (claimed, sent) = unsent(name);
    let (held, star) = unstarred(claimed);
    let (bare, mark) = held.strip_suffix('>')?.rsplit_once('<')?;
    let is_mark = mark == HERE || mark.len() == MARK;
    (is_mark && mark.bytes().all(|byte| byte.is_ascii_alphanumeric()))
        .then(|| (format!("{bare}{star}{sent}"), mark))
}

/// Whether `name` is one the author of a macro claims, and the document it is
/// used in does not.
pub(crate) fn is_marked(name: &str) -> bool {
    unmarked(name).is_some()
}

/// Whether `on` is what an effect fires on: a relation, or a set of them.
fn names_relations(on: &Syntax) -> bool {
    match on {
        Syntax::Constant(_) => true,
        on => phase::members(on).is_some_and(|members| {
            members
                .iter()
                .all(|member| matches!(member, Syntax::Constant(_)))
        }),
    }
}

/// `node` with each name in it that `rename` gives another written so: a
/// keyword, wherever it stands, and the key of a map or of a field.
fn renamed(node: &Syntax, rename: &mut dyn FnMut(&str) -> Option<String>) -> Syntax {
    match node {
        Syntax::Constant(_) => match node.as_label().and_then(&mut *rename) {
            Some(name) => phase::keyword(&name),
            None => node.clone(),
        },
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(renamed(operator, rename)),
            Parameters {
                items: (operand.items.iter())
                    .map(|item| renamed(item, rename))
                    .collect(),
                terms: (operand.terms.iter())
                    .map(|(key, term)| {
                        let key = rename(key).unwrap_or_else(|| key.clone());
                        (key, renamed(term, rename))
                    })
                    .collect(),
            },
        ),
        Syntax::Map(entries) => Syntax::Map(
            (entries.iter())
                .map(|(key, value)| {
                    let key = match key {
                        Syntax::Reference(name) => {
                            Syntax::Reference(rename(name).unwrap_or_else(|| name.clone()))
                        }
                        key => renamed(key, rename),
                    };
                    (key, renamed(value, rename))
                })
                .collect(),
        ),
        Syntax::Tuple(items) => {
            Syntax::Tuple(items.iter().map(|item| renamed(item, rename)).collect())
        }
        Syntax::Said(form, said) => Syntax::Said(
            Box::new(renamed(form, rename)),
            (said.iter())
                .map(|said| Said {
                    key: said.key.clone(),
                    values: (said.values.iter())
                        .map(|value| renamed(value, rename))
                        .collect(),
                })
                .collect(),
        ),
        Syntax::Variable(_) | Syntax::Blank | Syntax::Reference(_) => node.clone(),
    }
}

/// The names in `node` that [`renamed`] would ask of.
fn names_in(node: &Syntax, found: &mut BTreeSet<String>) {
    renamed(node, &mut |name| {
        if name.contains('/') {
            found.insert(name.to_string());
        }
        None
    });
}

/// The value of each conclusion of `core`: a template, or data.
fn concluded(core: &Core) -> impl Iterator<Item = &Syntax> {
    (core.assert.iter()).filter_map(|member| member.form.operand()?.items.get(1))
}

/// The names the claims in `node` are of, with no star: those a template
/// makes.
fn claims_made(node: &Syntax, made: &mut BTreeSet<String>) {
    if node.applies() == Some("concept")
        && let Some(name) = phase::claim::claimed(node)
    {
        made.insert(unstarred(name).0.to_string());
    }
    let mut each = |part: &Syntax| claims_made(part, made);
    match node {
        Syntax::Application(operator, operand) => {
            each(operator);
            (operand.items.iter().chain(operand.terms.values())).for_each(each);
        }
        Syntax::Map(entries) => entries.iter().for_each(|(_, value)| each(value)),
        Syntax::Tuple(items) => items.iter().for_each(each),
        _ => {}
    }
}

/// The names the templates of `core` write, with no `!`.
fn templates(core: &Core) -> BTreeSet<String> {
    let mut written = BTreeSet::new();
    concluded(core).for_each(|value| names_in(value, &mut written));
    written.iter().map(|name| unsent(name).0.into()).collect()
}

/// The claims among `relations`, which the author of `core` has given, of the
/// names its templates write, but for one a template claims itself: that is
/// claimed where the macro is used.
///
/// The claim a concept infers for its own name is none: a definition of the
/// concept may be written anywhere, and each is read by the name.
pub(super) fn of_author(core: &Core, relations: &Relations) -> Vec<Claim> {
    let mut made = BTreeSet::new();
    concluded(core).for_each(|value| claims_made(value, &mut made));
    templates(core)
        .iter()
        .filter(|name| !made.contains(unstarred(name).0))
        .flat_map(|name| own(relations, name))
        .cloned()
        .collect()
}

/// The relations the forms a rule expands to are sure to read or write, and
/// the names they define themselves, with no star.
///
/// A keyword is a relation where it stands as one in a fact of Dialog's own
/// words, and where a handler of a page posts it. As a value, elsewhere in
/// markup or as a part of another macro's form it may be data, and is not told
/// here.
#[derive(Default)]
struct Named {
    relations: BTreeSet<String>,
    defined: BTreeSet<String>,
    /// Whether another macro's form stands where a claim may, and so may be
    /// expanded to one.
    may_claim: bool,
}

impl Named {
    fn of(core: &Core) -> Named {
        let mut named = Named::default();
        let expansions = (core.assert.iter())
            .flat_map(|member| facts(&member.form))
            .filter(|(relation, _)| unstarred(relation).0 == EXPANSION);
        for (_, value) in expansions {
            // Without a backtick the value is a variable, or data.
            if value.applies() == Some(QUASIQUOTE)
                && let Some(template) = value.operand().and_then(|of| of.items.first())
            {
                // A template is held with a struct as one part of a call, and
                // the core forms are read by field.
                let template = template.clone().folded();
                claims_made(&template, &mut named.defined);
                named.form(&template, true);
            }
        }
        named
    }

    /// The commands the markup in `node` posts. Under an attribute named
    /// `on…` a page takes a send and nothing else, so its relation is no data.
    fn posted(&mut self, node: &Syntax) {
        match node {
            Syntax::Tuple(items) => {
                let attributes = match items.get(1) {
                    Some(Syntax::Map(entries)) => &entries[..],
                    _ => &[],
                };
                for (key, value) in attributes {
                    if key_of(key).is_some_and(|name| name.len() > 2 && name.starts_with("on"))
                        && phase::subjectless(send(value))
                    {
                        self.relations.extend(relations_of(send(value)));
                    }
                }
                items.iter().for_each(|item| self.posted(item));
            }
            Syntax::Application(_, operand) => {
                (operand.items.iter().chain(operand.terms.values()))
                    .for_each(|part| self.posted(part));
            }
            Syntax::Map(entries) => entries.iter().for_each(|(_, value)| self.posted(value)),
            _ => {}
        }
    }

    /// Those of `form`, which stands where a document's do if `outermost`.
    fn form(&mut self, form: &Syntax, outermost: bool) {
        if let Some(members) = phase::members(form) {
            members
                .into_iter()
                .for_each(|member| self.form(member, outermost));
            return;
        }
        if phase::is_fact(form) {
            self.relations.extend(relations_of(form));
            return;
        }
        for rule in crate::rule::each(form) {
            self.word(&rule, outermost);
        }
    }

    /// Those of `form`, one of Dialog's words or a host's.
    fn word(&mut self, form: &Syntax, outermost: bool) {
        let items = form.operand().map_or(&[][..], |parts| &parts.items);
        match form.applies() {
            // The first part names what the form defines.
            Some(word @ (WHILE | HTML)) => {
                if let Some((head, body)) = items.split_first() {
                    let defined = relations_of(head).into_iter();
                    (self.defined).extend(defined.map(|name| unstarred(&name).0.to_string()));
                    if word == HTML {
                        self.posted(head);
                    }
                    body.iter().for_each(|part| self.form(part, false));
                }
            }
            Some("rule" | "assert" | "retract" | "uninstall" | "unless" | ASK | QUERY) => {
                items.iter().for_each(|part| self.form(part, false));
            }
            Some("deduce" | "induce") => {
                let sides = form
                    .operand()
                    .into_iter()
                    .flat_map(|parts| parts.terms.values());
                items
                    .iter()
                    .chain(sides)
                    .for_each(|part| self.form(part, false));
            }
            Some("concept") | None => {}
            Some(_) => self.may_claim |= outermost,
        }
    }
}

/// The send of a handler, `(:app/post! {…})`: written alone, or under `:assert`
/// among its options.
fn send(handler: &Syntax) -> &Syntax {
    let Syntax::Map(options) = handler else {
        return handler;
    };
    let mut sends = (options.iter()).filter(|(key, _)| key_of(key) == Some("assert"));
    sends.next().map_or(handler, |(_, send)| send)
}

/// The name an entry of a map is under.
fn key_of(key: &Syntax) -> Option<&str> {
    match key {
        Syntax::Reference(name) => Some(name),
        key => key.as_label(),
    }
}

/// The relation a rule concludes what a form comes to by.
const EXPANSION: &str = "syntax-expansion";

/// The names of the relations `fact` is of.
fn relations_of(fact: &Syntax) -> Vec<String> {
    let names: Vec<&str> = match fact {
        Syntax::Application(relation, _) if phase::subjectless(fact) => {
            relation.as_label().into_iter().collect()
        }
        _ => facts(fact).map(|(relation, _)| relation).collect(),
    };
    (names.into_iter())
        .filter(|name| name.contains('/') || of_syntax(name))
        .map(str::to_string)
        .collect()
}

/// The first relation the templates of `read` name that its author claims
/// nowhere, neither in what the rule says of its names nor in `relations`, as
/// the error that asks for the claim. A relation written in full needs none.
pub(super) fn unclaimed(read: &Read, relations: &Relations) -> Option<Error> {
    let named = Named::of(&read.core);
    if named.may_claim {
        return None;
    }
    let is_claimed = |name: &str| {
        attribute_shape(name)
            || of_syntax(name)
            || named.defined.contains(unstarred(name).0)
            || read.names.iter().any(|claim| claim.name == name)
            || relations.claims(name).iter().any(|claim| !claim.concept)
    };
    let name = named.relations.iter().find(|name| !is_claimed(name))?;
    Some(match relations.undeclared(name) {
        Error::Undeclared(name) => Error::Unclaimed(name),
        misnamed => misnamed,
    })
}

/// Why the text that defines the rule `read` is refused for how a claim of a
/// name its templates write is spelled, its own `:names` or one `relations`
/// has. A rule already stored is not asked: it means what its claims say.
pub(super) fn unspelled(read: &Read, relations: &Relations) -> Option<Error> {
    let claims = of_author(&read.core, relations);
    (read.names.iter().chain(&claims)).find_map(Claim::unspelled)
}

/// The claims `relations` has of `name` that a document wrote.
fn own<'a>(relations: &'a Relations, name: &str) -> impl Iterator<Item = &'a Claim> {
    let claims = relations.claims(name).iter();
    claims.filter(|claim| !claim.concept && claim.layer.is_none())
}

/// The claims the rule `core` says its names by, `:names #{(concept …)}`; `None`
/// where it says none. Each is of the name the templates use it by, with a star
/// or without, whichever it is written with.
pub(super) fn said(core: &Core) -> Result<Option<Vec<Claim>>, Error> {
    let Some(names) = core.key(NAMES) else {
        return Ok(None);
    };
    let claims = phase::members(names).ok_or_else(|| {
        Error::Refused(format!(
            "`:{NAMES}` {names}: it is the set of the concepts of the names a rule's templates \
             write, `#{{(concept :app/greeting :the demo.app/greeting :as text)}}`"
        ))
    })?;
    let written = templates(core);
    let mut said = Vec::new();
    for claim in claims {
        let (claim, _) = Claim::marked(claim).map_err(|(_, error)| error)?;
        let names = claim.names().into_iter();
        let used: Vec<_> = names.filter(|of| written.contains(&of.name)).collect();
        match used.is_empty() {
            true => said.push(claim),
            false => said.extend(used),
        }
    }
    Ok(Some(said))
}

/// `claims` as a rule about syntax says them ([`said`]).
pub(super) fn form(claims: &[Claim]) -> Syntax {
    phase::set(claims.iter().map(Claim::unstarred).collect())
}

/// `claims` as they are stored with the rule.
pub(super) fn stored(claims: &[Claim]) -> Result<Names, Error> {
    let mut names = Names::new();
    for claim in claims {
        let (bare, _) = unstarred(&claim.name);
        names
            .entry(bare.to_string())
            .or_default()
            .push(claimed(claim)?);
    }
    Ok(names)
}

/// The claims `names` are: an error for one a document could not have
/// written, whoever stored it.
pub(super) fn read(names: &Names) -> Result<Vec<Claim>, Error> {
    let mut claims = Vec::new();
    for (name, held) in names {
        for held in held {
            let unread = || {
                Error::Refused(format!(
                    "what it says the name `:{name}` means is no concept this release reads"
                ))
            };
            let claim = of(name, held)
                .and_then(|form| Claim::held(&form).ok())
                .map(|(claim, _)| claim)
                .ok_or_else(unread)?;
            // One claim is written in one way, and is one line to write.
            let line = crate::parse(&claim.unstarred().to_string()).map_err(|_| unread())?;
            let [line] = line.as_slice() else {
                return Err(unread());
            };
            // It is held for one of the names it gives, with a star or without.
            let again = Claim::marked(line).is_ok_and(|(line, _)| {
                (line.names().iter()).any(|name| claimed(name).is_ok_and(|name| says(&name, held)))
            });
            if !again {
                return Err(unread());
            }
            claims.push(match unranked(&held.kind) == held.kind {
                true => claim.of_no_rank(),
                false => claim,
            });
        }
    }
    Ok(claims)
}

/// Whether `one` and `other` are one claim, in whatever order each lists the
/// cases of a choice.
fn says(one: &Claimed, other: &Claimed) -> bool {
    one.the == other.the && one.many == other.many && unranked(&one.kind) == unranked(&other.kind)
}

/// `claim` as it is stored: the relation, whether it is of many values, and
/// the type of a value.
fn claimed(claim: &Claim) -> Result<Claimed, Error> {
    // A collection's entries are kept in a domain, which has no name.
    let the = match claim.the.contains('/') {
        true => claim.the.clone(),
        false => format!("/{}", claim.the),
    };
    let the =
        (the.parse::<Relation>()).map_err(|error| Error::InvalidRelation(error.to_string()))?;
    let kind = data(&claim.value)?;
    Ok(Claimed {
        the,
        many: claim.cardinality == Cardinality::Many,
        kind: match claim.optional() {
            true => map([("option", kind)])?,
            false => kind,
        },
    })
}

/// The form of the claim `held` is of `name`: `None` where it is none.
fn of(name: &str, held: &Claimed) -> Option<Syntax> {
    let name = match held.many {
        true => format!("{name}*"),
        false => name.to_string(),
    };
    let kind = match member(&held.kind, "option") {
        Some(kind) => phase::apply("option", vec![kind_of(&kind)?.form()]),
        None => kind_of(&held.kind)?.form(),
    };
    let head = Syntax::Application(
        Box::new(phase::keyword(&name)),
        Parameters {
            items: vec![kind],
            terms: BTreeMap::new(),
        },
    );
    let the = held.the.as_str();
    let the = phase::keyword(the.strip_prefix('/').unwrap_or(the));
    Some(phase::apply("concept", vec![head, the]))
}

/// `kind` as plain data.
fn data(kind: &Type) -> Result<Value, Error> {
    let text = |word: &str| Value::String(word.to_string());
    Ok(match kind {
        Type::Any => text("any"),
        Type::Keyword => text("keyword"),
        Type::Word(word) => text(word),
        Type::Enum(cases) => {
            let ranked = cases.is_ranked();
            let cases = cases.iter().map(|case| match phase::keyword(case) {
                Syntax::Constant(case) => Ok(case),
                _ => Err(Error::Refused(format!("`:{case}` is no keyword"))),
            });
            composite(cases_held(ranked, cases.collect::<Result<Vec<_>, _>>()?))?
        }
        Type::Record(members) => {
            let mut held = Vec::with_capacity(members.len());
            for (name, field) in members {
                let kind = data(&field.kind)?;
                let kind = match field.optional {
                    true => map([("option", kind)])?,
                    false => kind,
                };
                held.push((text(name), kind));
            }
            map([("record", composite(Composite::map(held))?)])?
        }
        Type::Keyed { key, value } => map([("key", text(key)), ("value", data(value)?)])?,
    })
}

/// The type `value` says, by [`data`]. What it gives is read again as a
/// claim's before it is used, so a word that is none is found there.
fn kind_of(value: &Value) -> Option<Type> {
    if let Value::String(word) = value {
        return Some(match word.as_str() {
            "any" => Type::Any,
            "keyword" => Type::Keyword,
            word => Type::Word(word.to_string()),
        });
    }
    let Value::Composite(composite) = value else {
        return None;
    };
    if matches!(composite.kind(), CompositeKind::Set | CompositeKind::Tuple) {
        return cases_of(composite).map(Type::Enum);
    }
    if let Some(Value::Composite(members)) = member(value, "record") {
        let mut fields = Vec::new();
        for (name, held) in members.entries() {
            let Value::String(name) = name else {
                return None;
            };
            let option = member(&held, "option");
            let optional = option.is_some();
            let kind = flat(&option.unwrap_or(held))?;
            fields.push((name, Field { kind, optional }));
        }
        return Some(Type::Record(fields));
    }
    let (Value::String(key), held) = (member(value, "key")?, member(value, "value")?) else {
        return None;
    };
    Some(Type::Keyed {
        key,
        value: Box::new(flat(&held)?),
    })
}

/// The type `value` says where it is a word or a set of cases: a claim holds
/// no record and no collection within one, and what nests deeper is none.
fn flat(value: &Value) -> Option<Type> {
    let is_flat = match value {
        Value::Composite(cases) => {
            matches!(cases.kind(), CompositeKind::Set | CompositeKind::Tuple)
        }
        value => matches!(value, Value::String(_)),
    };
    is_flat.then(|| kind_of(value)).flatten()
}

/// What the map `value` holds under `key`.
fn member(value: &Value, key: &str) -> Option<Value> {
    let Value::Composite(composite) = value else {
        return None;
    };
    (composite.is_map().then(|| composite.entries()).into_iter())
        .flatten()
        .find(|(held, _)| matches!(held, Value::String(held) if held == key))
        .map(|(_, value)| value)
}

fn map<const N: usize>(entries: [(&str, Value); N]) -> Result<Value, Error> {
    let entries = entries.map(|(key, value)| (Value::String(key.to_string()), value));
    composite(Composite::map(entries))
}

fn composite(made: Result<Composite, dialog_corpus::CompositeError>) -> Result<Value, Error> {
    made.map(Value::Composite)
        .map_err(|error| Error::Refused(error.to_string()))
}

/// What the names mean that the rules of one reading write in their
/// templates.
#[derive(Clone, Debug, Default)]
pub(super) struct Meanings {
    /// The claims of each name as [`marked`], with no `!`.
    claims: BTreeMap<String, Vec<Claim>>,
    /// By the operator of a form, what the rules about it say of names.
    by_word: BTreeMap<String, About>,
    /// The same of the rules about a form of any operator.
    of_any: About,
}

/// What the rules that one form leads to say of the names a rule says the
/// meaning of, each with no `!`.
#[derive(Clone, Debug, Default)]
struct About {
    /// The names a pattern or a premise of them says.
    says: BTreeSet<String>,
    /// The marks of the names of `says` they write where another of them reads
    /// it, which are written with none: `None` where the author claims none.
    writes: BTreeMap<String, BTreeSet<Option<String>>>,
}

/// One rule, by the forms and the relations it reads and concludes.
struct Reads {
    /// The operators of the forms it reads, `None` where it reads one of any.
    words: Option<BTreeSet<String>>,
    /// The relations it reads beside `:syntax-form`.
    relations: BTreeSet<String>,
    concludes: BTreeSet<String>,
    /// The names its patterns and premises say, with no `!`.
    says: BTreeSet<String>,
}

impl Reads {
    /// A premise whose relation is a variable, `(?f ?any ?r)`, is refused in a
    /// rule about syntax, so every relation a rule reads is one it names. If
    /// that is ever taken, such a premise reads what any rule concludes.
    fn of(core: &Core) -> Reads {
        let mut words = BTreeSet::new();
        let (mut relations, mut concludes) = (BTreeSet::new(), BTreeSet::new());
        let mut names = BTreeSet::new();
        let (mut any, mut forms) = (false, false);
        for member in core.when.iter().chain(core.unless.iter().flatten()) {
            names_in(&member.form, &mut names);
            for (relation, value) in facts(&member.form) {
                if relation != FORM {
                    relations.insert(relation.to_string());
                    continue;
                }
                forms = true;
                let pattern = match value.applies() {
                    Some(QUASIQUOTE | QUOTE) => value.operand().and_then(|of| of.items.first()),
                    _ => Some(value),
                };
                match pattern.and_then(Syntax::applies) {
                    Some(word) => {
                        words.insert(word.to_string());
                    }
                    None => any = true,
                }
            }
        }
        for member in &core.assert {
            concludes.extend(facts(&member.form).map(|(relation, _)| relation.to_string()));
        }
        // One that reads neither is of every form.
        any |= !forms && relations.is_empty();
        Reads {
            words: (!any).then_some(words),
            relations,
            concludes,
            says: names
                .iter()
                .map(|name| unsent(name).0.to_string())
                .collect(),
        }
    }

    /// The places among `rules` of those at `from`, and of each that reads
    /// what one of them concludes.
    fn after(rules: &[Reads], from: impl Iterator<Item = usize>) -> BTreeSet<usize> {
        let mut found: BTreeSet<usize> = from.collect();
        let mut open: Vec<usize> = found.iter().copied().collect();
        while let Some(at) = open.pop() {
            for (reader, rule) in rules.iter().enumerate() {
                if !rule.relations.is_disjoint(&rules[at].concludes) && found.insert(reader) {
                    open.push(reader);
                }
            }
        }
        found
    }
}

/// The relation a form is read by.
const FORM: &str = "syntax-form";

/// Each relation `fact` names and the value beside it.
fn facts(fact: &Syntax) -> impl Iterator<Item = (&str, &Syntax)> {
    let items = fact.operand().map_or(&[][..], |parts| &parts.items);
    let (pairs, _) = items.as_chunks::<2>();
    pairs
        .iter()
        .filter_map(|[relation, value]| Some((relation.as_label()?, value)))
}

impl Meanings {
    /// `rules` with each name of their templates marked with what it means,
    /// and what the marks are.
    pub(super) fn mark(rules: &[Read]) -> Result<(Meanings, Vec<Read>), Error> {
        let mut meanings = Meanings::default();
        // By rule, the mark of each name it says the meaning of.
        let mut marks: Vec<BTreeMap<String, String>> = Vec::new();
        for rule in rules {
            let mut by_name: BTreeMap<&str, Vec<&Claim>> = BTreeMap::new();
            for claim in &rule.names {
                by_name.entry(&claim.name).or_default().push(claim);
            }
            let mut of_rule = BTreeMap::new();
            for (name, claims) in by_name {
                let held = claims.iter().map(|claim| {
                    let held = claimed(claim)?.value();
                    held.map_err(|error| Error::Refused(error.to_string()))
                });
                let held = composite(Composite::set(held.collect::<Result<Vec<_>, _>>()?))?;
                let hash = held.reference().as_bytes().to_base58();
                let mark: String = hash.chars().take(MARK).collect();
                let claims = claims.into_iter().cloned().collect();
                meanings.claims.insert(marked(name, &mark), claims);
                of_rule.insert(name.to_string(), mark);
            }
            marks.push(of_rule);
        }
        if meanings.claims.is_empty() {
            return Ok((meanings, rules.to_vec()));
        }
        let known: BTreeSet<&String> = marks.iter().flat_map(|of_rule| of_rule.keys()).collect();
        let mut reads: Vec<Reads> = rules.iter().map(|rule| Reads::of(&rule.core)).collect();
        for rule in &mut reads {
            rule.says.retain(|name| known.contains(name));
        }
        // By rule, the names that another says of what it concludes: they are
        // compared as they are written, so they are written with no mark.
        let compared: Vec<BTreeSet<String>> = (reads.iter())
            .map(|rule| {
                let next = (reads.iter().enumerate())
                    .filter(|(_, reader)| !reader.relations.is_disjoint(&rule.concludes))
                    .map(|(at, _)| at);
                let after = Reads::after(&reads, next);
                after
                    .iter()
                    .flat_map(|at| reads[*at].says.iter().cloned())
                    .collect()
            })
            .collect();
        let about = |word: Option<&str>| {
            let reads_it = |rule: &Reads| match (&rule.words, word) {
                (None, _) => true,
                (Some(words), Some(word)) => words.contains(word),
                (Some(_), None) => false,
            };
            let first = (reads.iter().enumerate()).filter(|(_, rule)| reads_it(rule));
            let mut about = About::default();
            for at in Reads::after(&reads, first.map(|(at, _)| at)) {
                about.says.extend(reads[at].says.iter().cloned());
                let mut written = BTreeSet::new();
                concluded(&rules[at].core).for_each(|value| names_in(value, &mut written));
                for name in written {
                    let (claimed, _) = unsent(&name);
                    if compared[at].contains(claimed) {
                        let writes = about.writes.entry(claimed.to_string()).or_default();
                        writes.insert(marks[at].get(claimed).cloned());
                    }
                }
            }
            about
        };
        meanings.of_any = about(None);
        let words = reads
            .iter()
            .filter_map(|rule| rule.words.as_ref())
            .flatten();
        meanings.by_word = words
            .map(|word| (word.clone(), about(Some(word))))
            .collect();
        let read = rules
            .iter()
            .zip(&marks)
            .zip(&compared)
            .map(|((rule, marks), compared)| {
                let mut rule = rule.clone();
                for member in &mut rule.core.assert {
                    let value =
                        (member.form.operand_mut()).and_then(|parts| parts.items.get_mut(1));
                    let Some(value) = value else {
                        continue;
                    };
                    *value = renamed(value, &mut |name| {
                        let (claimed, _) = unsent(name);
                        match marks.get(claimed) {
                            _ if compared.contains(claimed) => None,
                            Some(mark) => Some(marked(name, mark)),
                            // The author claims none, whatever the form has by
                            // the name.
                            None if known.contains(&claimed.to_string()) => {
                                Some(marked(name, HERE))
                            }
                            None => None,
                        }
                    });
                }
                rule
            });
        let read = read.collect();
        Ok((meanings, read))
    }

    /// The name `name` is marked of, with its claims, where it is one of
    /// these.
    fn meaning(&self, name: &str) -> Option<(String, &[Claim])> {
        let (plain, _) = unmarked(name)?;
        let claims = self.claims.get(unsent(name).0)?;
        Some((plain, claims))
    }

    /// `node` as an author is shown it, with no mark.
    pub(super) fn shown(&self, node: &Syntax) -> Syntax {
        match self.claims.is_empty() {
            true => node.clone(),
            false => renamed(node, &mut |name| Some(self.meaning(name)?.0)),
        }
    }

    /// `name` as it is written, with no mark.
    pub(super) fn written(&self, name: &str) -> String {
        self.meaning(name).map_or_else(|| name.into(), |of| of.0)
    }

    /// The claims `name`, which may have its colon, is marked of, as they are
    /// written.
    pub(super) fn claims_of(&self, name: &str) -> String {
        let claims = self.meaning(name.trim_start_matches(':'));
        let claims = claims.into_iter().flat_map(|(_, claims)| claims);
        let claims: Vec<String> = claims
            .map(|claim| phase::claim::spelled(&claim.form).to_string())
            .collect();
        claims.join(" ")
    }

    /// The names in `text`, marked, each once.
    fn within(&self, text: &str) -> Vec<&String> {
        let named = |name: &&String| text.contains(name.trim_end_matches('*'));
        self.claims.keys().filter(named).collect()
    }

    /// `text` as an author is told it, with no mark. Where a name in it is one
    /// `relations`, those of the document it is told in, has of another
    /// relation, which it is of is said after.
    pub(super) fn told(&self, text: &str, relations: &Relations) -> String {
        let mut told = text.to_string();
        let mut others = Vec::new();
        for name in self.within(text) {
            let Some((plain, claims)) = self.meaning(name) else {
                continue;
            };
            told = told.replace(name.trim_end_matches('*'), plain.trim_end_matches('*'));
            if own(relations, &plain).next().is_some() && !self.is_own(name, relations) {
                let claims: Vec<String> = (claims.iter())
                    .map(|claim| format!("`{}`", phase::claim::spelled(&claim.form)))
                    .collect();
                others.push(format!(
                    "`:{plain}` is what the author of the macro declares, {}",
                    claims.join(" and ")
                ));
            }
        }
        match others.is_empty() {
            true => told,
            false => format!("{told} (here {})", others.join("; ")),
        }
    }

    /// Whether what `name`, as [`marked`], means is what `relations` say of the
    /// name.
    fn is_own(&self, name: &str, relations: &Relations) -> bool {
        let Some((plain, claims)) = self.meaning(name) else {
            return false;
        };
        let here = relations.claims(unsent(&plain).0);
        let all = |of: &[Claim], among: &[Claim]| {
            let among: Vec<_> = among.iter().map(|claim| claimed(claim).ok()).collect();
            (of.iter()).all(|claim| !claim.concept && among.contains(&claimed(claim).ok()))
        };
        all(here, claims) && all(claims, here)
    }

    /// `form`, made of core forms alone, with a mark left on a name where it
    /// names a relation and means another than `relations`, those of the
    /// document, say. `used` gets each such name, with no `!`. Anywhere else a
    /// name is data and has none.
    pub(super) fn placed(
        &self,
        form: &Syntax,
        relations: &Relations,
        used: &mut BTreeSet<String>,
    ) -> Syntax {
        if self.claims.is_empty() {
            return form.clone();
        }
        let mut named = |name: &str| {
            let (plain, _) = self.meaning(name)?;
            let (claimed, _) = unsent(name);
            if self.is_own(claimed, relations) {
                return Some(plain);
            }
            used.insert(claimed.to_string());
            None
        };
        self.place(form, &mut named)
    }

    fn place(&self, form: &Syntax, named: &mut dyn FnMut(&str) -> Option<String>) -> Syntax {
        match form {
            Syntax::Application(operator, operand) => {
                let word = match &**operator {
                    Syntax::Reference(word) => Some(word.as_str()),
                    _ => None,
                };
                if matches!(word, Some(QUOTE | QUASIQUOTE | "concept")) {
                    return self.shown(form);
                }
                // A handler's send has the parts of its record as its own.
                let sent = phase::subjectless(form)
                    || (operator.as_label().is_some() && !phase::is_fact(form));
                if sent || phase::is_fact(form) {
                    // A relation, and the value after it, by turns. A value is
                    // no relation, and what a handler in it sends is.
                    let operator = match sent {
                        true => renamed(operator, named),
                        false => self.shown(operator),
                    };
                    let items = operand.items.iter().enumerate();
                    let items = items.map(|(at, item)| match !sent && at % 2 == 0 {
                        true => renamed(item, named),
                        false => self.place(item, named),
                    });
                    let items = items.collect();
                    let terms = operand.terms.iter().map(|(key, term)| {
                        let key = self.meaning(key).map_or_else(|| key.clone(), |of| of.0);
                        (key, self.place(term, named))
                    });
                    return Syntax::Application(
                        Box::new(operator),
                        Parameters {
                            items,
                            terms: terms.collect(),
                        },
                    );
                }
                let mut items: Vec<Syntax> = Vec::with_capacity(operand.items.len());
                for (at, item) in operand.items.iter().enumerate() {
                    // What an effect is triggered by, and what `:on` names.
                    let trigger = (at == 0 && word == Some("rule"))
                        || (at
                            .checked_sub(1)
                            .and_then(|before| operand.items.get(before)))
                        .is_some_and(|before| before.as_label() == Some("on"));
                    items.push(match (trigger, item) {
                        (true, on) if names_relations(on) => renamed(item, named),
                        _ => self.place(item, named),
                    });
                }
                let terms = operand.terms.iter().map(|(key, term)| {
                    let term = match (key.as_str(), term) {
                        ("on", on) if names_relations(on) => renamed(term, named),
                        _ => self.place(term, named),
                    };
                    let key = self.meaning(key).map_or_else(|| key.clone(), |of| of.0);
                    (key, term)
                });
                let terms = terms.collect();
                Syntax::Application(
                    Box::new(self.place(operator, named)),
                    Parameters { items, terms },
                )
            }
            Syntax::Map(entries) => Syntax::Map(
                (entries.iter())
                    .map(|(key, value)| {
                        let names =
                            matches!(phase::member(key), Some("on")) && names_relations(value);
                        let value = match names {
                            true => renamed(value, named),
                            false => self.place(value, named),
                        };
                        let key = Syntax::Map(vec![(key.clone(), Syntax::Blank)]);
                        let key = match self.shown(&key) {
                            Syntax::Map(mut entries) => entries.remove(0).0,
                            other => other,
                        };
                        (key, value)
                    })
                    .collect(),
            ),
            Syntax::Tuple(items) => {
                Syntax::Tuple(items.iter().map(|item| self.place(item, named)).collect())
            }
            Syntax::Said(form, said) => {
                Syntax::Said(Box::new(self.place(form, named)), said.clone())
            }
            other => self.shown(other),
        }
    }

    /// The claims of the names `used`, as they are marked: what declares them
    /// to the compiler.
    pub(super) fn claims<'a>(
        &'a self,
        used: &'a BTreeSet<String>,
    ) -> impl Iterator<Item = Claim> + 'a {
        used.iter().flat_map(|name| {
            let claims = self.claims.get(name).into_iter().flatten();
            claims.filter_map(|claim| {
                let form = renamed(&claim.form, &mut |of| {
                    (of == claim.name).then(|| name.clone())
                });
                Claim::held(&form).ok().map(|(claim, _)| claim)
            })
        })
    }

    /// Whether no rule says what a name means.
    pub(super) fn is_empty(&self) -> bool {
        self.claims.is_empty()
    }

    /// The claims of every name, as they are marked.
    pub(super) fn every(&self) -> impl Iterator<Item = Claim> {
        let every = self.claims.keys().cloned().collect();
        self.claims(&every).collect::<Vec<_>>().into_iter()
    }

    /// `form` as the patterns of the rules about it read it, and what is to be
    /// marked again in what is made of it. A name with no mark means what
    /// `document` says of it, the claims of the text the form is of.
    pub(super) fn plain(&self, form: &Syntax, document: Option<&Relations>) -> (Syntax, Marked) {
        let about = form.applies().and_then(|word| self.by_word.get(word));
        let about = about.unwrap_or(&self.of_any);
        // One mark for one meaning, whoever wrote the name.
        let meant =
            |name: &str, mark: Option<String>| mark.or_else(|| self.mark_of(name, document?));
        let mut found: BTreeMap<String, BTreeSet<Option<String>>> = (about.writes.iter())
            .map(|(name, marks)| {
                let marks = marks.iter().map(|mark| meant(name, mark.clone()));
                (name.clone(), marks.collect())
            })
            .collect();
        let plain = renamed(form, &mut |name| {
            let of = unmarked(name).filter(|_| self.claims.contains_key(unsent(name).0));
            let (plain, mark) = match of {
                Some((plain, mark)) => (plain, Some(mark.to_string())),
                None => (name.to_string(), None),
            };
            let (claimed, _) = unsent(&plain);
            if !about.says.contains(claimed) {
                return None;
            }
            let marks = found.entry(claimed.to_string()).or_default();
            marks.insert(meant(claimed, mark));
            Some(plain)
        });
        (plain, Marked { found })
    }

    /// The mark of `name` where it means what `document` says of it.
    fn mark_of(&self, name: &str, document: &Relations) -> Option<String> {
        self.claims.keys().find_map(|of| {
            let (plain, mark) = unmarked(of)?;
            (plain == name && self.is_own(of, document)).then(|| mark.to_string())
        })
    }
}

/// The names of a form that some pattern says, each with the marks it had
/// there: `None` for one that means what the document says, where no author of a
/// rule claims the same.
#[derive(Clone, Debug, Default)]
pub(super) struct Marked {
    found: BTreeMap<String, BTreeSet<Option<String>>>,
}

impl Marked {
    /// Why nothing is made of the form: one name of it means two things, and a
    /// pattern that says the name takes either.
    pub(super) fn refusal(&self, plain: &Syntax) -> Option<Error> {
        let (name, _) = self.found.iter().find(|(_, marks)| marks.len() > 1)?;
        Some(Error::TwoMeanings(plain.to_string(), name.clone()))
    }

    /// `made`, what a round made of the form, with each name that has no mark
    /// for a pattern to read it marked as it was. One of a template whose author
    /// claims it nowhere has none.
    pub(super) fn again(&self, made: &Syntax) -> Syntax {
        renamed(made, &mut |name| {
            if let Some((plain, HERE)) = unmarked(name) {
                return Some(plain);
            }
            let marks = self.found.get(unsent(name).0)?;
            let mark = marks.iter().next()?.as_ref()?;
            Some(marked(name, mark))
        })
    }
}
