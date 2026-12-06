//! Relations: the agreed spelling of a fact, `(subject :relation value)`,
//! `claim`, the form that declares a relation that is stored, and the
//! forms over them written in that spelling.
//!
//! ```clj
//! ; Whether it has been picked up.
//! (claim (entity :grocery/done boolean)
//!   {:the :demo.grocery/done :cardinality :one})
//!
//! (assert (item:1 :grocery/done false))
//! (select (?item :grocery/done false))
//! ```
//!
//! A claim gives a short name (`:grocery/done`) the subject it is of (the
//! type word `entity` for any entity, or a named one, `:invoke!`), the
//! value's type, the attribute its facts are kept under (`:the`), the
//! cardinality and, under `:in`, the layer. A fact that names the
//! relation is read, or written, as a fact of that attribute, with the
//! claim's type, cardinality and layer: the expander is given the line
//! the older spelling writes,
//! `(demo.grocery/done of: ?item is: false as: :boolean cardinality: :one)`,
//! and everything after that is as it was.
//!
//! - A fact of several relations, `(?t :todo/title ?x :todo/status :todo)`,
//!   is one fact a relation: among premises each is a premise, and as a
//!   head each is a rule of its own over the same premises.
//! - A record value, `{:title text :due (option text)}`, is kept whole:
//!   each fact's record is one composite value under the claim's
//!   attribute, so the members of one invocation of a command stay
//!   together. A read names the members it wants, `{:title ?t}`, and
//!   matches a record holding more; a write names every member not typed
//!   `(option …)`; a variable binds the record whole.
//! - A keyed collection, `{text entity}` or `{keyword any}`, is kept an
//!   entry a key, under the claim's attribute as a domain:
//!   `:the :app.list/item` keeps the entry at `"a"` as `app.list.item/a`.
//!   A fact names one entry, `{?position ?todo}`; a keyword key is the
//!   text of its name.
//! - `(option ?x)` as a value reads a fact that may be missing.
//!
//! The forms over facts:
//!
//! - `(assert head premise…)` and `(retract head premise…)`, with a head
//!   in the agreed spelling and premises, are rules; `(assert* [head…]
//!   premise…)` and `(retract* [head…] premise…)` take several heads, a
//!   rule each over the same premises. Pairs of a keyword and a value
//!   right after the head, `:name :todo/add`, are about the definition,
//!   and are read and dropped: a rule has no place for them yet, and its
//!   description is the comment above it.
//! - `(concept (?s :rel {:m ?m …}) premise…)` is the concept `rel` of
//!   those fields, and `(?s :rel {:m v})` a use of it naming some.
//! - `(query (?s :rel {:m ?m …}) premise…)` is the query `rel` answering
//!   the record, and `(query (?s :rel ?v) …)` one answering `?v`.
//! - A formula is `(input name output)`: `(?d boolean/not ?f)`, or with
//!   several inputs a record of them, `({:of ?a :with ?b} math/sum ?c)`;
//!   `({:todo ?t} entity/from ?e)` derives an entity from a record. A
//!   constraint is `(?a = ?b)`, `(?a != ?b)`, `(?a < ?b)` and so on.
//! - A premise whose relation is a variable, `(:invoke! ?name ?payload)`,
//!   on a named subject ranges over the claims declared on that subject:
//!   its rule is one rule a claim.
//!
//! A fact whose relation nothing declares is refused
//! ([`Error::Undeclared`]), at the relation as written. Claims,
//! concepts and queries are read before anything else in a document, so
//! the order they are written in does not matter, and each stays
//! declared for the documents after it.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::Value;

use crate::Error;
use crate::compile::ENGINE_FORMULAS;
use crate::diagnostic::Diagnostic;
use crate::pattern::REST;
use crate::primitive::TYPES;
use crate::syntax::{self, Parameters, Syntax};
use crate::written::{Path, Segment};

/// A relation a fact may name: one a `claim` declares, stored, or one a
/// `concept` or a `query` in the agreed spelling derives.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Relation {
    /// Stored, as its claim says.
    Claimed(Box<Claim>),
    /// Derived by a concept or a query.
    Derived(Derived),
}

/// A relation a `concept` or a `query` derives.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Derived {
    /// `concept` or `query`.
    word: String,
    /// Whether its value is a record of fields.
    record: bool,
}

/// A relation a `claim` declares.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Claim {
    /// The subject it is of: `None` for any entity, the type word
    /// `entity`; the entity itself where the claim names one, `:invoke!`.
    subject: Option<Syntax>,
    /// The type of its value.
    value: Kind,
    /// The attribute its facts are kept under: `demo.grocery/done`.
    the: String,
    /// `one` or `many`.
    cardinality: String,
    /// The layer its facts are kept in, `control`, where the claim says.
    layer: Option<String>,
    /// The claim as written, for what a refusal says.
    form: Syntax,
}

/// The type of a relation's value.
#[derive(Clone, Debug, PartialEq)]
enum Kind {
    /// One value: the `as:` of the line, or none for `any`.
    Scalar(Option<Syntax>),
    /// A record of members, kept whole as one composite value.
    Record(BTreeMap<String, Member>),
    /// A keyed collection, an entry a key: the `as:` of an entry's
    /// value, or none for `any`.
    Keyed(Option<Syntax>),
}

/// A member of a record.
#[derive(Clone, Debug, PartialEq)]
struct Member {
    /// Whether it is typed `(option …)`: a write may leave it out.
    optional: bool,
}

/// A refusal at a path inside the tree being read.
type Refusal = (Path, Error);

/// What reading the relations of a document made of it.
#[derive(Debug, Default)]
pub(crate) struct Read {
    /// The trees, each written in the older spelling where it used the
    /// agreed one: what the expander is given in its place.
    pub trees: Vec<Syntax>,
    /// The trees beyond the first one tree became, by the tree: a head
    /// of several facts is a rule a fact.
    pub more: BTreeMap<usize, Vec<Syntax>>,
    /// The trees that are claims: they declare and give no rule.
    pub claims: BTreeSet<usize>,
    /// The trees that were written again: a refusal of what they became
    /// is said at the tree, not inside it.
    pub rewritten: BTreeSet<usize>,
    /// The trees refused here, each with its refusal.
    pub refused: BTreeMap<usize, Diagnostic>,
}

/// Read the claims, concepts and queries among `trees` into
/// `relations`, then write every tree that uses the agreed spelling in
/// the older one.
pub(crate) fn read(trees: &[Syntax], relations: &mut BTreeMap<String, Relation>) -> Read {
    let mut read = Read {
        trees: trees.to_vec(),
        ..Read::default()
    };
    // The claims first, so a fact may come before its claim.
    let mut declared: BTreeMap<String, usize> = BTreeMap::new();
    for (at, tree) in trees.iter().enumerate() {
        if tree.applies() != Some("claim") {
            continue;
        }
        read.claims.insert(at);
        match claimed(tree) {
            Ok((name, claim)) => {
                let claim = Relation::Claimed(Box::new(claim));
                if let Some(earlier) = declared.get(&name)
                    && relations.get(&name) != Some(&claim)
                {
                    let error = Error::Twice(
                        format!(":{name}"),
                        trees[*earlier].to_string(),
                        tree.to_string(),
                    );
                    read.refused.insert(
                        at,
                        Diagnostic::refused(Some(tree.clone()), vec![Segment::Item(at)], error),
                    );
                    continue;
                }
                declared.insert(name.clone(), at);
                relations.insert(name, claim);
            }
            Err((inside, error)) => {
                let mut path = vec![Segment::Item(at)];
                path.extend(inside);
                read.refused
                    .insert(at, Diagnostic::refused(Some(tree.clone()), path, error));
            }
        }
    }
    // Then what concepts and queries in the agreed spelling derive.
    for (at, tree) in trees.iter().enumerate() {
        let Some(word @ ("concept" | "query")) = tree.applies() else {
            continue;
        };
        let Some(head) = tree.operand().and_then(|operand| operand.items.first()) else {
            continue;
        };
        if !is_fact(head) {
            continue;
        }
        let Some((name, value)) =
            head.operand()
                .and_then(|operand| match operand.items.as_slice() {
                    [relation, value] => relation.as_label().map(|name| (name, value)),
                    _ => None,
                })
        else {
            continue;
        };
        if declared.contains_key(name) || matches!(relations.get(name), Some(Relation::Claimed(_)))
        {
            let error = Error::Refused(format!(
                "{tree} derives `:{name}`, which a claim declares stored: a relation is \
                 stored or derived, never both"
            ));
            read.refused.insert(
                at,
                Diagnostic::refused(
                    Some(tree.clone()),
                    vec![Segment::Item(at), Segment::Item(0)],
                    error,
                ),
            );
            continue;
        }
        relations.insert(
            name.to_string(),
            Relation::Derived(Derived {
                word: word.to_string(),
                record: matches!(value, Syntax::Map(_)),
            }),
        );
    }
    let lower = Lower {
        relations,
        fresh: Cell::new(0),
    };
    for (at, tree) in trees.iter().enumerate() {
        if read.claims.contains(&at) || read.refused.contains_key(&at) {
            continue;
        }
        match lower.rewrite(tree) {
            Ok(None) => {}
            Ok(Some(mut became)) if !became.is_empty() => {
                read.rewritten.insert(at);
                let first = became.remove(0);
                read.trees[at] = first;
                if !became.is_empty() {
                    read.more.insert(at, became);
                }
            }
            Ok(Some(_)) => {}
            Err((inside, error)) => {
                let mut path = vec![Segment::Item(at)];
                path.extend(inside);
                let form = node_at(tree, &path[1..])
                    .cloned()
                    .unwrap_or_else(|| tree.clone());
                read.refused
                    .insert(at, Diagnostic::refused(Some(form), path, error));
            }
        }
    }
    read
}

/// The short name and the claim `tree`, a `(claim …)`, declares.
fn claimed(tree: &Syntax) -> Result<(String, Claim), Refusal> {
    let refused = |path: Path, message: String| (path, Error::Refused(message));
    let shape = || {
        format!(
            "{tree} is no claim: a claim is `(claim (entity :name type) {{:the :domain/name \
             :cardinality :one}})`"
        )
    };
    let operand = tree
        .operand()
        .ok_or_else(|| refused(Path::new(), shape()))?;
    let [relation, map] = operand.items.as_slice() else {
        return Err(refused(Path::new(), shape()));
    };
    if !operand.terms.is_empty() {
        return Err(refused(Path::new(), shape()));
    }
    let Syntax::Application(subject, parts) = relation else {
        return Err(refused(vec![Segment::Item(0)], shape()));
    };
    let [name, value] = parts.items.as_slice() else {
        return Err(refused(vec![Segment::Item(0)], shape()));
    };
    let subject = match &**subject {
        Syntax::Reference(word) if word == "entity" => None,
        constant @ Syntax::Constant(Value::Entity(_)) => Some(constant.clone()),
        other => {
            return Err(refused(
                vec![Segment::Item(0), Segment::Operator],
                format!(
                    "{tree} is of {other}: a claim's subject is the type `entity`, or a named \
                     entity, `:invoke!`"
                ),
            ));
        }
    };
    let name = name.as_label().ok_or_else(|| {
        refused(
            vec![Segment::Item(0), Segment::Item(0)],
            format!(
                "{tree} names the relation {name}: a relation is named by a keyword, `:todo/title`"
            ),
        )
    })?;
    let value = kind(value).map_err(|error| (vec![Segment::Item(0), Segment::Item(1)], error))?;
    let Syntax::Map(entries) = map else {
        return Err(refused(vec![Segment::Item(1)], shape()));
    };
    let mut the = None;
    let mut cardinality = None;
    let mut layer = None;
    for (at, (key, said)) in entries.iter().enumerate() {
        let path = vec![Segment::Item(1), Segment::Value(at)];
        match field(key) {
            Some("the") => {
                let attribute = said.as_label().filter(|attribute| {
                    attribute
                        .split_once('/')
                        .is_some_and(|(domain, name)| domain.contains('.') && !name.is_empty())
                });
                let Some(attribute) = attribute else {
                    return Err(refused(
                        path,
                        format!(
                            "{tree} keeps its facts under {said}: `:the` is an attribute, a \
                             dotted domain and a name, `:demo.grocery/done`"
                        ),
                    ));
                };
                the = Some(attribute.to_string());
            }
            Some("cardinality") => match said.as_label() {
                Some(word @ ("one" | "many")) => cardinality = Some(word.to_string()),
                _ => {
                    return Err(refused(
                        path,
                        format!("{tree} gives `:cardinality` {said}: it is `:one` or `:many`"),
                    ));
                }
            },
            Some("in") => match said.as_label() {
                Some(word) => layer = Some(word.to_string()),
                None => {
                    return Err(refused(
                        path,
                        format!("{tree} gives `:in` {said}: a layer is a keyword, `:control`"),
                    ));
                }
            },
            _ => {
                return Err(refused(
                    vec![Segment::Item(1), Segment::Key(at)],
                    format!(
                        "{tree} says {key}: a claim says `:the`, `:cardinality` and, for a \
                         layer, `:in`"
                    ),
                ));
            }
        }
    }
    let the = the.ok_or_else(|| {
        refused(
            vec![Segment::Item(1)],
            format!("{tree} says no `:the`: the attribute its facts are kept under"),
        )
    })?;
    let cardinality = cardinality.ok_or_else(|| {
        refused(
            vec![Segment::Item(1)],
            format!("{tree} says no `:cardinality`: `:one` or `:many`"),
        )
    })?;
    Ok((
        name.to_string(),
        Claim {
            subject,
            value,
            the,
            cardinality,
            layer,
            form: tree.clone(),
        },
    ))
}

/// The type a claim writes for a value.
fn kind(written: &Syntax) -> Result<Kind, Error> {
    match written {
        // A keyed collection: one entry, its key a type word.
        Syntax::Map(entries)
            if entries.len() == 1
                && matches!(&entries[0].0, Syntax::Reference(word) if is_type_word(word)) =>
        {
            let (key, value) = &entries[0];
            if !matches!(key, Syntax::Reference(word) if word == "text" || word == "keyword") {
                return Err(Error::Unsupported(format!(
                    "the keyed collection {written}: a key is `text` or `keyword`"
                )));
            }
            scalar(value).map(Kind::Keyed).map_err(|_| {
                Error::Unsupported(format!(
                    "the keyed collection {written}: an entry's value is typed `text`, `entity`, \
                     `boolean`, a number, `keyword`, `any` or an enum"
                ))
            })
        }
        Syntax::Map(entries) if entries.iter().all(|(key, _)| field(key).is_some()) => {
            let mut members = BTreeMap::new();
            for (key, member) in entries {
                let name = field(key).unwrap_or_default().to_string();
                let (member, optional) = match option(member) {
                    Some(inner) => (inner, true),
                    None => (member, false),
                };
                scalar(member).map_err(|_| {
                    Error::Unsupported(format!(
                        "the member `:{name}` typed {member}: a member of a record is typed \
                         `text`, `entity`, `boolean`, a number, `keyword`, `any` or an enum, \
                         `[:todo :done]`"
                    ))
                })?;
                members.insert(name, Member { optional });
            }
            Ok(Kind::Record(members))
        }
        Syntax::Map(_) => Err(Error::Unsupported(format!(
            "the collection {written}: a keyed collection is one entry whose key is a type, \
             `{{text entity}}`"
        ))),
        Syntax::Application(operator, _) if matches!(&**operator, Syntax::Reference(word) if word == "list") => {
            Err(Error::Unsupported(format!(
                "the list {written}: a value typed `(list …)` is a later step"
            )))
        }
        _ if option(written).is_some() => Err(Error::Refused(format!(
            "{written}: `(option …)` types a member of a record; a relation of a value that \
             may be missing is read with `(option ?x)`"
        ))),
        other => scalar(other).map(Kind::Scalar),
    }
}

/// Whether `word` types a value: a type, `keyword` or `any`.
fn is_type_word(word: &str) -> bool {
    word == "keyword" || word == "any" || TYPES.contains(&word)
}

/// The `as:` a type word or an enum is written as on a line, or none for
/// `any`.
fn scalar(written: &Syntax) -> Result<Option<Syntax>, Error> {
    let label = |word: &str| syntax::entity(&format!("{word}:")).map(Syntax::Constant);
    match written {
        Syntax::Reference(word) if word == "any" => Ok(None),
        // A keyword, `:todo`, is read as the entity it is.
        Syntax::Reference(word) if word == "keyword" => label("entity").map(Some),
        Syntax::Reference(word) if TYPES.contains(&word.as_str()) => label(word).map(Some),
        Syntax::Tuple(cases)
            if !cases.is_empty() && cases.iter().all(|case| case.as_label().is_some()) =>
        {
            Ok(Some(written.clone()))
        }
        other => Err(Error::Refused(format!(
            "{other} is no type: a value is typed `text`, `entity`, `boolean`, `natural`, \
             `integer`, `float`, `keyword`, `any`, an enum `[:todo :done]`, a record \
             `{{:title text}}` or a keyed collection `{{text entity}}`"
        ))),
    }
}

/// The field name a key of a map is: `:title`, read as the name
/// `title`, or the label itself. A type word, `text`, is a name too, and
/// tells a keyed collection, `{text entity}`, only by being one.
fn field(key: &Syntax) -> Option<&str> {
    match key {
        Syntax::Reference(name) if !name.contains(['/', '.']) && !is_type_word(name) => Some(name),
        other => other.as_label(),
    }
}

/// What `(word x)` holds, for `option` and `distinct`.
fn wrapped<'a>(written: &'a Syntax, word: &str) -> Option<&'a Syntax> {
    match written {
        Syntax::Application(operator, operand)
            if matches!(&**operator, Syntax::Reference(name) if name == word)
                && operand.terms.is_empty() =>
        {
            match operand.items.as_slice() {
                [inner] => Some(inner),
                _ => None,
            }
        }
        _ => None,
    }
}

/// What `(option x)` holds.
fn option(written: &Syntax) -> Option<&Syntax> {
    wrapped(written, "option")
}

/// What `(distinct x)` or `(option x)` holds, or `x` itself: what a head
/// of the older spelling writes for it.
fn bare(written: &Syntax) -> Syntax {
    wrapped(written, "distinct")
        .or_else(|| option(written))
        .cloned()
        .unwrap_or_else(|| written.clone())
}

/// Whether `tree` is written as a fact, `(subject :relation value …)`:
/// an application whose operator is a subject, a variable, `_` or an
/// entity, and whose first part is a relation. A variable in the first
/// part is a relation only where the subject is an entity: a pattern of
/// a rule about syntax, `(?name ?this … ?fields)`, is no fact.
fn is_fact(tree: &Syntax) -> bool {
    let Syntax::Application(subject, operand) = tree else {
        return false;
    };
    if !operand.terms.is_empty() {
        return false;
    }
    let Some(first) = operand.items.first() else {
        return false;
    };
    match &**subject {
        Syntax::Variable(_) | Syntax::Blank => first.as_label().is_some(),
        Syntax::Constant(Value::Entity(_)) => {
            first.as_label().is_some() || matches!(first, Syntax::Variable(_))
        }
        _ => false,
    }
}

/// The input, the name and the output of a formula written
/// `(input name output)`: `(?d boolean/not ?f)`, `(?a = ?b)`.
fn formula_parts(tree: &Syntax) -> Option<(&Syntax, &str, &Syntax)> {
    let Syntax::Application(input, operand) = tree else {
        return None;
    };
    if !operand.terms.is_empty() {
        return None;
    }
    let [Syntax::Reference(name), output] = operand.items.as_slice() else {
        return None;
    };
    match &**input {
        Syntax::Variable(_) | Syntax::Blank | Syntax::Constant(_) | Syntax::Map(_) => {
            Some((&**input, name.as_str(), output))
        }
        _ => None,
    }
}

/// Whether any part of `tree` is written as a fact or as a formula of
/// the agreed spelling.
fn uses_facts(tree: &Syntax) -> bool {
    if is_fact(tree) || formula_parts(tree).is_some() {
        return true;
    }
    match tree {
        Syntax::Application(operator, operand) => {
            uses_facts(operator)
                || operand.items.iter().any(uses_facts)
                || operand.terms.values().any(uses_facts)
        }
        Syntax::Tuple(items) => items.iter().any(uses_facts),
        Syntax::Map(entries) => entries
            .iter()
            .any(|(key, value)| uses_facts(key) || uses_facts(value)),
        _ => false,
    }
}

/// A fact's lines and what they need to hold beside them.
#[derive(Default)]
struct Lowered {
    /// The lines of the older spelling, one a relation.
    lines: Vec<Syntax>,
    /// Premises the lines need: the key of an entry written as a
    /// constant, said of the variable the line keys by.
    premises: Vec<Syntax>,
}

/// Writing the agreed spelling in the older one, with the relations
/// declared so far.
struct Lower<'a> {
    relations: &'a BTreeMap<String, Relation>,
    /// The variables this writing has made, so far.
    fresh: Cell<usize>,
}

impl Lower<'_> {
    /// A variable of the writing's own.
    fn fresh(&self, what: &str) -> String {
        let next = self.fresh.get() + 1;
        self.fresh.set(next);
        format!("{what}-{next}")
    }

    /// `tree` in the older spelling, as one tree or several, or `None`
    /// where it does not use the agreed one.
    fn rewrite(&self, tree: &Syntax) -> Result<Option<Vec<Syntax>>, Refusal> {
        // A rule about syntax is a template: what it matches is not read.
        let head = tree.operand().and_then(|operand| operand.items.first());
        if tree.applies() == Some("rule")
            && head
                .and_then(Syntax::applies)
                .is_some_and(|word| matches!(word, "syntax" | "warning"))
        {
            return Ok(None);
        }
        if !uses_facts(tree) {
            return Ok(None);
        }
        // A fact on its own is data: it is asserted.
        if is_fact(tree) {
            let lowered = self.lines(tree, &Path::new(), true)?;
            return Ok(Some(written(
                "assert",
                lowered.lines,
                &lowered.premises,
                &Parameters::default(),
            )));
        }
        // A premise whose relation is a variable, on a named subject, is
        // a rule a claim on that subject.
        if let Some(expanded) = self.over_claims(tree)? {
            return Ok(Some(expanded));
        }
        let operand = tree.operand().cloned().unwrap_or_default();
        match tree.applies() {
            Some(word @ ("assert" | "retract")) => {
                let Some(head) = operand.items.first() else {
                    return Ok(None);
                };
                if !is_fact(head) {
                    let premises = self.premises(&operand.items, 1, &Path::new(), false)?;
                    return Ok(Some(ruled(
                        word,
                        vec![head.clone()],
                        &operand.terms,
                        premises,
                    )));
                }
                let lowered = self.lines(head, &vec![Segment::Item(0)], true)?;
                let premises = self.premises(&operand.items, 1, &Path::new(), true)?;
                Ok(Some(effects(word, lowered, premises, &operand.terms)))
            }
            // The starred words are no form of their own: in the older
            // spelling a document may define them as macros.
            Some(starred) if starred == "assert*" || starred == "retract*" => {
                let word = starred.trim_end_matches('*');
                let Some(Syntax::Tuple(heads)) = operand.items.first() else {
                    return Err((
                        vec![Segment::Item(0)],
                        Error::Refused(format!(
                            "({starred} …) takes its heads in a list: `({starred} [(?a :rel v) \
                             (?b :rel v)] premise…)`"
                        )),
                    ));
                };
                let mut lowered = Lowered::default();
                for (at, head) in heads.iter().enumerate() {
                    let path = vec![Segment::Item(0), Segment::Item(at)];
                    if !is_fact(head) {
                        return Err((
                            path,
                            Error::Refused(format!(
                                "{head} is no fact: a head of `{starred}` is written \
                                 `(subject :relation value)`"
                            )),
                        ));
                    }
                    let one = self.lines(head, &path, true)?;
                    lowered.lines.extend(one.lines);
                    lowered.premises.extend(one.premises);
                }
                let premises = self.premises(&operand.items, 1, &Path::new(), true)?;
                Ok(Some(effects(word, lowered, premises, &operand.terms)))
            }
            Some("rule") => {
                let Some(head) = operand.items.first() else {
                    return Ok(None);
                };
                let fact_head = is_fact(head);
                let mut needs = Vec::new();
                // `(assert fact)`, `(retract fact)`, `(report fact)` or the
                // fact itself, derived.
                let heads = match head {
                    _ if fact_head => {
                        let lowered = self.lines(head, &vec![Segment::Item(0)], false)?;
                        needs = lowered.premises;
                        lowered.lines
                    }
                    Syntax::Application(operator, inner)
                        if matches!(head.applies(), Some("assert" | "retract"))
                            && inner.items.len() == 1
                            && is_fact(&inner.items[0]) =>
                    {
                        let lowered = self.lines(
                            &inner.items[0],
                            &vec![Segment::Item(0), Segment::Item(0)],
                            true,
                        )?;
                        needs = lowered.premises;
                        lowered
                            .lines
                            .into_iter()
                            .map(|line| {
                                Syntax::Application(
                                    operator.clone(),
                                    Parameters {
                                        items: vec![line],
                                        terms: inner.terms.clone(),
                                    },
                                )
                            })
                            .collect()
                    }
                    other => vec![other.clone()],
                };
                let mut premises = self.premises(&operand.items, 1, &Path::new(), fact_head)?;
                premises.extend(needs);
                Ok(Some(ruled("rule", heads, &operand.terms, premises)))
            }
            Some("select") => {
                let mut read = self.premises(&operand.items, 0, &Path::new(), false)?;
                // A select reports its first part. A fact of several
                // relations asked on its own reports its first relation
                // and reads them all.
                if operand.items.len() == 1
                    && read.len() > 1
                    && let Some(first) = read.first().cloned()
                {
                    read.insert(0, first);
                }
                Ok(Some(vec![apply_with("select", read, &operand.terms)]))
            }
            Some(word @ ("concept" | "query")) => {
                let Some(head) = operand.items.first() else {
                    return Ok(None);
                };
                let mut premises = self.premises(&operand.items, 1, &Path::new(), is_fact(head))?;
                let head = if is_fact(head) {
                    let (head, answer) = self.derived_head(word, head)?;
                    premises.extend(answer);
                    head
                } else {
                    head.clone()
                };
                let mut items = vec![head];
                items.extend(premises);
                Ok(Some(vec![apply_with(word, items, &operand.terms)]))
            }
            // Anything else is left as written: what reads it says what it
            // makes of a fact in it.
            _ => Ok(None),
        }
    }

    /// The head of the older spelling for a concept's or a query's head
    /// in the agreed one, and what a query adds to its premises to
    /// answer it: `(query (?t :todo/card {:title ?x}) …)` is
    /// `(query (todo/card ?t is: ?r) … (is ?r {:title ?x}))`.
    fn derived_head(&self, word: &str, head: &Syntax) -> Result<(Syntax, Vec<Syntax>), Refusal> {
        let (Syntax::Application(subject, operand), true) = (head, is_fact(head)) else {
            return Err((vec![Segment::Item(0)], refuse_head(word, head)));
        };
        let [relation, value] = operand.items.as_slice() else {
            return Err((vec![Segment::Item(0)], refuse_head(word, head)));
        };
        let name = relation.as_label().unwrap_or_default().to_string();
        let mut terms = BTreeMap::new();
        let mut answer = Vec::new();
        match (word, value) {
            ("concept", Syntax::Map(entries)) => {
                for (at, (key, member)) in entries.iter().enumerate() {
                    let Some(label) = field(key) else {
                        return Err((
                            vec![Segment::Item(0), Segment::Item(1), Segment::Key(at)],
                            Error::Refused(format!(
                                "{head} names the field {key}: a field is a keyword, `:title`"
                            )),
                        ));
                    };
                    terms.insert(label.to_string(), bare(member));
                }
            }
            ("query", Syntax::Map(entries)) => {
                let record = Syntax::Variable(self.fresh("record"));
                let entries = entries
                    .iter()
                    .map(|(key, member)| (key.clone(), bare(member)))
                    .collect();
                answer.push(apply("is", vec![record.clone(), Syntax::Map(entries)]));
                terms.insert("is".to_string(), record);
            }
            (_, value) => {
                terms.insert("is".to_string(), bare(value));
            }
        }
        Ok((
            Syntax::Application(
                Box::new(Syntax::Reference(name)),
                Parameters {
                    items: vec![(**subject).clone()],
                    terms,
                },
            ),
            answer,
        ))
    }

    /// The trees a rule whose premise names its relation by a variable
    /// on a named subject, `(:invoke! ?name ?payload)`, is: one a claim
    /// on that subject, the variable the claim's name in each. `None`
    /// where no premise does.
    fn over_claims(&self, tree: &Syntax) -> Result<Option<Vec<Syntax>>, Refusal> {
        if !matches!(
            tree.applies(),
            Some("assert" | "retract" | "assert*" | "retract*")
        ) {
            return Ok(None);
        }
        let Some(operand) = tree.operand() else {
            return Ok(None);
        };
        let ranging = operand
            .items
            .iter()
            .enumerate()
            .skip(1)
            .find_map(|(at, item)| {
                let Syntax::Application(subject, parts) = item else {
                    return None;
                };
                match (&**subject, parts.items.first(), is_fact(item)) {
                    (Syntax::Constant(Value::Entity(_)), Some(Syntax::Variable(name)), true) => {
                        Some((at, (**subject).clone(), name.clone()))
                    }
                    _ => None,
                }
            });
        let Some((at, subject, variable)) = ranging else {
            return Ok(None);
        };
        let names: Vec<&String> = self
            .relations
            .iter()
            .filter_map(|(name, relation)| match relation {
                Relation::Claimed(claim) if claim.subject.as_ref() == Some(&subject) => Some(name),
                _ => None,
            })
            .collect();
        if names.is_empty() {
            return Err((
                vec![Segment::Item(at), Segment::Item(0)],
                Error::Refused(format!(
                    "{} names its relation by ?{variable}, and no claim is declared on {subject}: \
                     a relation named by a variable ranges over the claims on its subject",
                    operand.items[at]
                )),
            ));
        }
        let mut trees = Vec::new();
        for name in names {
            let label = syntax::entity(&format!("{name}:"))
                .map(Syntax::Constant)
                .map_err(|error| (Path::new(), error))?;
            let one = substitute(tree, &variable, &label);
            match self.rewrite(&one)? {
                Some(became) => trees.extend(became),
                None => trees.push(one),
            }
        }
        Ok(Some(trees))
    }

    /// The premises among `items` from `from`, each fact a line a
    /// relation and each formula of the agreed spelling as the older one
    /// writes it. Where `attributes` is so, the pairs of a keyword and a
    /// value written right after the head, `:name :todo/add`, are facts
    /// about the definition and not premises. They are left out: a rule
    /// of the older spelling has no place for them, and its description
    /// is the comment above it.
    fn premises(
        &self,
        items: &[Syntax],
        from: usize,
        base: &Path,
        attributes: bool,
    ) -> Result<Vec<Syntax>, Refusal> {
        let mut read = Vec::new();
        let mut at = from;
        if attributes {
            while at + 1 < items.len() && !matches!(items[at], Syntax::Application(..)) {
                at += 2;
            }
        }
        for (index, item) in items.iter().enumerate().skip(at) {
            let mut path = base.clone();
            path.push(Segment::Item(index));
            if is_fact(item) {
                let lowered = self.lines(item, &path, false)?;
                read.extend(lowered.lines);
                read.extend(lowered.premises);
            } else if let Some(parts) = formula_parts(item) {
                read.push(self.formula(item, parts, &path)?);
            } else if item.applies() == Some("unless")
                && let Some(operand) = item.operand()
            {
                let inner = self.premises(&operand.items, 0, &path, false)?;
                read.push(apply_with("unless", inner, &operand.terms));
            } else {
                read.push(item.clone());
            }
        }
        Ok(read)
    }

    /// A formula of the agreed spelling, `(input name output)`, as the
    /// older spelling writes it.
    fn formula(
        &self,
        tree: &Syntax,
        (input, name, output): (&Syntax, &str, &Syntax),
        path: &Path,
    ) -> Result<Syntax, Refusal> {
        let label = |word: &str| {
            syntax::entity(&format!("{word}:"))
                .map(Syntax::Constant)
                .map_err(|error| (path.clone(), error))
        };
        let terms = |pairs: Vec<(&str, Syntax)>| {
            pairs
                .into_iter()
                .map(|(key, value)| (key.to_string(), value))
                .collect::<BTreeMap<_, _>>()
        };
        let record = |what: &str| -> Result<Vec<(String, Syntax)>, Refusal> {
            let Syntax::Map(entries) = input else {
                return Ok(Vec::new());
            };
            entries
                .iter()
                .map(|(key, value)| {
                    let key = match key {
                        Syntax::Constant(Value::String(text)) => Some(text.as_str()),
                        other => field(other).or_else(|| keyword_name(other)),
                    };
                    match key {
                        Some(key) => Ok((key.to_string(), value.clone())),
                        None => Err((
                            path.clone(),
                            Error::Unsupported(format!(
                                "{tree} gives {what} a record whose key is not a name: a key \
                                 a variable gives is a later step"
                            )),
                        )),
                    }
                })
                .collect()
        };
        Ok(match name {
            "=" => Syntax::Application(
                Box::new(Syntax::Reference("==".into())),
                Parameters {
                    items: vec![input.clone()],
                    terms: terms(vec![("is", output.clone())]),
                },
            ),
            "!=" => Syntax::Application(
                Box::new(Syntax::Reference("!=".into())),
                Parameters {
                    items: vec![input.clone()],
                    terms: terms(vec![("is", output.clone())]),
                },
            ),
            "<" | "<=" | ">" | ">=" => Syntax::Application(
                Box::new(Syntax::Reference(name.into())),
                Parameters {
                    items: vec![input.clone()],
                    terms: terms(vec![("", output.clone())]),
                },
            ),
            "entity/from" => {
                if !matches!(input, Syntax::Map(_)) {
                    return Err((
                        path.clone(),
                        Error::Refused(format!(
                            "{tree} derives an entity from {input}: `entity/from` takes a \
                             record, `({{:todo ?t}} entity/from ?e)`"
                        )),
                    ));
                }
                // A key's name is a parameter name of `(:id …)`, which
                // names no domain: `todo/create` is `todo-create`.
                let mut parts: BTreeMap<String, Syntax> = record("`entity/from`")?
                    .into_iter()
                    .map(|(key, value)| (key.replace(['/', '.'], "-"), value))
                    .collect();
                parts.insert("is".into(), output.clone());
                Syntax::Application(
                    Box::new(label("id")?),
                    Parameters {
                        items: vec![Syntax::Reference("entity.from".into())],
                        terms: parts,
                    },
                )
            }
            engine if ENGINE_FORMULAS.iter().any(|(known, _)| *known == engine) => {
                let mut parts: BTreeMap<String, Syntax> =
                    record(&format!("`{engine}`"))?.into_iter().collect();
                parts.insert("is".into(), output.clone());
                let items = match input {
                    Syntax::Map(_) => Vec::new(),
                    single => vec![single.clone()],
                };
                Syntax::Application(
                    Box::new(label(engine)?),
                    Parameters {
                        items,
                        terms: parts,
                    },
                )
            }
            "count" => {
                return Err((
                    path.clone(),
                    Error::Unsupported(format!(
                        "{tree} counts the rows its premises match: what is counted is a set \
                         a query gathers, `(?x :rel (distinct ?all))`, counted inside a record, \
                         `(is ?n {{:count (count ?all)}})`; a count of rows is a later step"
                    )),
                ));
            }
            other => {
                return Err((
                    path.clone(),
                    Error::Unsupported(format!(
                        "{tree} applies the formula {other}: the formulas are `=`, `!=`, `<`, \
                         `<=`, `>`, `>=`, `entity/from` and {}",
                        ENGINE_FORMULAS
                            .iter()
                            .map(|(name, _)| format!("`{name}`"))
                            .collect::<Vec<_>>()
                            .join(", ")
                    )),
                ));
            }
        })
    }

    /// The lines of the older spelling `fact` is, one a relation. `write`
    /// says the fact is written, where a record names every member not
    /// typed `(option …)`.
    fn lines(&self, fact: &Syntax, path: &Path, write: bool) -> Result<Lowered, Refusal> {
        let Syntax::Application(subject, operand) = fact else {
            return Ok(Lowered {
                lines: vec![fact.clone()],
                ..Lowered::default()
            });
        };
        let at = |index: usize| {
            let mut path = path.clone();
            path.push(Segment::Item(index));
            path
        };
        if operand.items.len() % 2 != 0 {
            return Err((
                at(operand.items.len() - 1),
                Error::Refused(format!(
                    "{fact} names a relation with no value: a fact is its subject and, for each \
                     relation, the relation and its value, `(?todo :todo/title ?title)`"
                )),
            ));
        }
        let mut lowered = Lowered::default();
        for (pair, written) in operand.items.chunks(2).enumerate() {
            let [relation, value] = written else {
                continue;
            };
            let Some(name) = relation.as_label() else {
                return Err((
                    at(2 * pair),
                    Error::Unsupported(format!(
                        "{fact} names its relation by {relation}: a relation named by a variable \
                         is read only as a premise of a rule on a named subject, \
                         `(:invoke! ?name ?payload)`, where it ranges over the claims on it"
                    )),
                ));
            };
            let relation = self
                .relations
                .get(name)
                .ok_or_else(|| (at(2 * pair), Error::Undeclared(format!(":{name}"))))?;
            let claim = match relation {
                Relation::Claimed(claim) => claim,
                Relation::Derived(derived) => {
                    let line = derived_line(fact, subject, name, value, derived, write)
                        .map_err(|error| (at(2 * pair + 1), error))?;
                    lowered.lines.push(line);
                    continue;
                }
            };
            if let (Some(of), Syntax::Constant(_)) = (&claim.subject, &**subject)
                && of != &**subject
            {
                return Err((
                    {
                        let mut path = path.clone();
                        path.push(Segment::Operator);
                        path
                    },
                    Error::Refused(format!(
                        "{fact} is of {subject}, and {} says `:{name}` is of {of}",
                        claim.form
                    )),
                ));
            }
            match &claim.value {
                Kind::Scalar(kind) => {
                    lowered
                        .lines
                        .push(line(&claim.the, subject, value, kind.as_ref(), claim, None))
                }
                Kind::Record(members) => {
                    record(fact, name, value, members, claim, write)
                        .map_err(|error| (at(2 * pair + 1), error))?;
                    lowered
                        .lines
                        .push(line(&claim.the, subject, value, None, claim, None));
                }
                Kind::Keyed(kind) => {
                    let Syntax::Map(entries) = value else {
                        return Err((
                            at(2 * pair + 1),
                            Error::Unsupported(format!(
                                "{fact} gives `:{name}` {value}: an entry of a keyed collection \
                                 is written `{{key value}}`; the collection bound whole is a \
                                 later step"
                            )),
                        ));
                    };
                    let [(key, entry)] = entries.as_slice() else {
                        return Err((
                            at(2 * pair + 1),
                            Error::Refused(format!(
                                "{fact} gives `:{name}` {value}: a fact names one entry, \
                                 `{{key value}}`"
                            )),
                        ));
                    };
                    // A variable key is left a variable in the line's
                    // name; a constant one is written in it.
                    let key = match key {
                        Syntax::Variable(variable) => format!("?{variable}"),
                        Syntax::Blank => format!("?{}", self.fresh("key")),
                        Syntax::Constant(Value::String(text)) => text.clone(),
                        // A keyword, `:todo/create`, is the symbol of its
                        // name, `todo-create`: a key holds no `/` or `.`.
                        keyword if keyword_name(keyword).is_some() => {
                            symbol(keyword_name(keyword).unwrap_or_default())
                        }
                        other => {
                            return Err((
                                at(2 * pair + 1),
                                Error::Refused(format!(
                                    "{fact} keys an entry by {other}: a key is text, a keyword \
                                     or a variable"
                                )),
                            ));
                        }
                    };
                    lowered.lines.push(line(
                        &member_domain(&claim.the),
                        subject,
                        entry,
                        kind.as_ref(),
                        claim,
                        Some(&key),
                    ));
                }
            }
        }
        Ok(lowered)
    }
}

/// What a record value of the claim `claim` must be: a map of the
/// members it declares, or a variable that binds it whole. A write names
/// every member not typed `(option …)`; a member read or written
/// `(option ?x)` is not spelled yet.
fn record(
    fact: &Syntax,
    name: &str,
    value: &Syntax,
    members: &BTreeMap<String, Member>,
    claim: &Claim,
    write: bool,
) -> Result<(), Error> {
    let entries = match value {
        Syntax::Map(entries) => entries,
        Syntax::Variable(_) | Syntax::Blank => return Ok(()),
        _ if option(value).is_some() => return Ok(()),
        other => {
            return Err(Error::Refused(format!(
                "{fact} gives `:{name}` {other}: a record is written `{{:member value}}`, or \
                 bound whole by a variable"
            )));
        }
    };
    let mut named = BTreeSet::new();
    for (key, member_value) in entries {
        let label = field(key).filter(|label| members.contains_key(*label));
        let Some(label) = label else {
            return Err(Error::Refused(format!(
                "{fact} gives `:{name}` the member :{}, and {} declares {}",
                field(key).map_or_else(|| key.to_string(), str::to_string),
                claim.form,
                members
                    .keys()
                    .map(|member| format!("`:{member}`"))
                    .collect::<Vec<_>>()
                    .join(", ")
            )));
        };
        if option(member_value).is_some() {
            return Err(Error::Unsupported(format!(
                "{fact} gives the member `:{label}` of `:{name}` as {member_value}: a member of a \
                 record that may be missing has no spelling in a pattern yet; name the members \
                 every record holds"
            )));
        }
        named.insert(label.to_string());
    }
    if write
        && let Some((missing, _)) = members
            .iter()
            .find(|(label, member)| !member.optional && !named.contains(*label))
    {
        return Err(Error::Refused(format!(
            "{fact} writes `:{name}` with no `:{missing}`, and only a member typed `(option …)` \
             may be left out"
        )));
    }
    Ok(())
}

/// The use of a concept or a query a fact in the agreed spelling is:
/// `(?i :grocery/item {:done false})` is `(grocery/item ?i done: false
/// ...)`, a read naming some of its fields.
fn derived_line(
    fact: &Syntax,
    subject: &Syntax,
    name: &str,
    value: &Syntax,
    derived: &Derived,
    write: bool,
) -> Result<Syntax, Error> {
    if write && derived.word == "query" {
        return Err(Error::Refused(format!(
            "{fact} writes `:{name}`, which a query computes: a query's answer is not written"
        )));
    }
    let mut items = vec![subject.clone()];
    let mut terms = BTreeMap::new();
    match (derived.word.as_str(), derived.record, value) {
        ("concept", true, Syntax::Map(entries)) => {
            for (key, member) in entries {
                let Some(label) = field(key) else {
                    return Err(Error::Refused(format!(
                        "{fact} names the field {key}: a field is a keyword, `:title`"
                    )));
                };
                terms.insert(label.to_string(), member.clone());
            }
            if !write {
                items.push(Syntax::Reference(REST.into()));
            }
        }
        ("concept", true, other) => {
            return Err(Error::Unsupported(format!(
                "{fact} gives the concept `:{name}` {other}: a concept is read by its fields, \
                 `{{:title ?t}}`"
            )));
        }
        (_, _, value) => {
            terms.insert("is".to_string(), value.clone());
        }
    }
    Ok(Syntax::Application(
        Box::new(Syntax::Reference(name.to_string())),
        Parameters { items, terms },
    ))
}

/// What a concept's or a query's head written otherwise is refused with.
fn refuse_head(word: &str, head: &Syntax) -> Error {
    Error::Refused(format!(
        "{head} is no head of a {word}: it is one relation of one subject, `(?t :todo/card \
         {{:title ?x}})`"
    ))
}

/// The domain the entries of a keyed collection kept under `the` are
/// kept in, and the one the record of a member was: `app.list/item`
/// gives `app.list.item`.
fn member_domain(the: &str) -> String {
    let (domain, name) = the.split_once('/').unwrap_or((the, ""));
    format!("{domain}.{name}")
}

/// The line of the older spelling for one relation of a fact. `key`,
/// where the relation is a keyed collection, is its entry's key as the
/// line's name writes it, `?k` or `a`, and `attribute` then the
/// collection's domain.
fn line(
    attribute: &str,
    subject: &Syntax,
    value: &Syntax,
    kind: Option<&Syntax>,
    claim: &Claim,
    key: Option<&str>,
) -> Syntax {
    let label = |word: &str| {
        syntax::entity(&format!("{word}:"))
            .map(Syntax::Constant)
            .unwrap_or_else(|_| Syntax::Reference(word.to_string()))
    };
    let (value, optional) = match option(value) {
        Some(inner) => (inner.clone(), true),
        None => (value.clone(), false),
    };
    let mut terms = BTreeMap::new();
    terms.insert("is".to_string(), value);
    if let Some(kind) = kind {
        terms.insert("as".to_string(), kind.clone());
    }
    terms.insert("cardinality".to_string(), label(&claim.cardinality));
    if let Some(layer) = &claim.layer {
        terms.insert("in".to_string(), label(layer));
    }
    if optional {
        terms.insert(
            "optional".to_string(),
            Syntax::Constant(Value::Boolean(true)),
        );
    }
    let attribute = match key {
        Some(key) => {
            terms.insert("by".to_string(), label("name"));
            format!("{attribute}/{key}")
        }
        None => attribute.to_string(),
    };
    Syntax::Application(
        Box::new(Syntax::Reference(attribute)),
        Parameters {
            items: vec![subject.clone()],
            terms,
        },
    )
}

/// The name a keyword written as a key is: `:todo/create`, read as a
/// label or as a name.
fn keyword_name(key: &Syntax) -> Option<&str> {
    match key {
        Syntax::Reference(name) if name != REST => Some(name),
        other => other.as_label(),
    }
}

/// The symbol a keyword's name keys an entry by: a symbol holds no `/`
/// or `.`, so `todo/create` is `todo-create`.
fn symbol(name: &str) -> String {
    name.replace(['/', '.'], "-")
}

/// `tree` with the variable `name` replaced by `by` wherever it stands.
fn substitute(tree: &Syntax, name: &str, by: &Syntax) -> Syntax {
    match tree {
        Syntax::Variable(variable) if variable == name => by.clone(),
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(substitute(operator, name, by)),
            Parameters {
                items: operand
                    .items
                    .iter()
                    .map(|item| substitute(item, name, by))
                    .collect(),
                terms: operand
                    .terms
                    .iter()
                    .map(|(label, term)| (label.clone(), substitute(term, name, by)))
                    .collect(),
            },
        ),
        Syntax::Tuple(items) => Syntax::Tuple(
            items
                .iter()
                .map(|item| substitute(item, name, by))
                .collect(),
        ),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (substitute(key, name, by), substitute(value, name, by)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// A write `word` of each of `lines`, with `premises` beside it: a
/// write made once, of every match of them.
fn written(word: &str, lines: Vec<Syntax>, premises: &[Syntax], terms: &Parameters) -> Vec<Syntax> {
    lines
        .into_iter()
        .map(|line| {
            let mut items = vec![line];
            items.extend(premises.iter().cloned());
            apply_with(word, items, &terms.terms)
        })
        .collect()
}

/// The rules or writes a head's lines make with `premises`: with
/// premises, a rule a line; with none, a write a line, made once.
fn effects(
    word: &str,
    lowered: Lowered,
    mut premises: Vec<Syntax>,
    terms: &BTreeMap<String, Syntax>,
) -> Vec<Syntax> {
    if premises.is_empty() {
        return written(
            word,
            lowered.lines,
            &lowered.premises,
            &Parameters::default(),
        );
    }
    premises.extend(lowered.premises);
    let heads = lowered
        .lines
        .into_iter()
        .map(|line| apply(word, vec![line]))
        .collect();
    ruled("rule", heads, terms, premises)
}

/// A rule `word` for each of `heads`, over `premises`.
fn ruled(
    word: &str,
    heads: Vec<Syntax>,
    terms: &BTreeMap<String, Syntax>,
    premises: Vec<Syntax>,
) -> Vec<Syntax> {
    heads
        .into_iter()
        .map(|head| {
            let mut items = vec![head];
            items.extend(premises.iter().cloned());
            apply_with(word, items, terms)
        })
        .collect()
}

/// The node at `path` inside `tree`: the form a refusal is about.
fn node_at<'a>(tree: &'a Syntax, path: &[Segment]) -> Option<&'a Syntax> {
    let Some((first, rest)) = path.split_first() else {
        return Some(tree);
    };
    let next = match (tree, first) {
        (Syntax::Application(_, operand), Segment::Item(at)) => operand.items.get(*at)?,
        (Syntax::Application(_, operand), Segment::Term(name)) => operand.terms.get(name)?,
        (Syntax::Application(operator, _), Segment::Operator) => operator,
        (Syntax::Tuple(items), Segment::Item(at)) => items.get(*at)?,
        (Syntax::Map(entries), Segment::Key(at)) => &entries.get(*at)?.0,
        (Syntax::Map(entries), Segment::Value(at)) => &entries.get(*at)?.1,
        _ => return None,
    };
    node_at(next, rest)
}

/// `(name items…)`.
fn apply(name: &str, items: Vec<Syntax>) -> Syntax {
    apply_with(name, items, &BTreeMap::new())
}

/// `(name items… terms…)`.
fn apply_with(name: &str, items: Vec<Syntax>, terms: &BTreeMap<String, Syntax>) -> Syntax {
    Syntax::Application(
        Box::new(Syntax::Reference(name.to_string())),
        Parameters {
            items,
            terms: terms.clone(),
        },
    )
}
