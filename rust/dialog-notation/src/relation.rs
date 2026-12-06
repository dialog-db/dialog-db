//! Relations: the agreed spelling of a fact, `(subject :relation value)`,
//! and `claim`, the form that declares a relation.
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
//! - A record value, `{:title text :due (option text)}`, is kept as an
//!   attribute a member, under the claim's attribute as a domain:
//!   `:the :app.todo/create` keeps `:title` as `app.todo.create/title`.
//!   A read names the members it wants; a write names every member not
//!   typed `(option …)`.
//! - `(option ?x)` as a value reads a fact that may be missing.
//!
//! A fact whose relation no claim declares is refused
//! ([`Error::Undeclared`]), at the relation as written. Claims are read
//! before anything else in a document, so the order they are written in
//! does not matter, and a claim stays declared for the documents after
//! it, as a concept does.

use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::Value;

use crate::Error;
use crate::diagnostic::Diagnostic;
use crate::primitive::TYPES;
use crate::syntax::{self, Parameters, Syntax};
use crate::written::{Path, Segment};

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
    /// A record of members, each kept as an attribute of its own.
    Record(BTreeMap<String, Member>),
}

/// A member of a record.
#[derive(Clone, Debug, PartialEq)]
struct Member {
    /// Its type, as the `as:` of its line, or none for `any`.
    kind: Option<Syntax>,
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

/// Read the claims among `trees` into `claims`, then write every tree
/// that uses the agreed spelling in the older one.
pub(crate) fn read(trees: &[Syntax], claims: &mut BTreeMap<String, Claim>) -> Read {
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
                if let Some(earlier) = declared.get(&name)
                    && claims.get(&name) != Some(&claim)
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
                claims.insert(name, claim);
            }
            Err((inside, error)) => {
                let mut path = vec![Segment::Item(at)];
                path.extend(inside);
                read.refused
                    .insert(at, Diagnostic::refused(Some(tree.clone()), path, error));
            }
        }
    }
    for (at, tree) in trees.iter().enumerate() {
        if read.claims.contains(&at) {
            continue;
        }
        match rewrite(tree, claims) {
            Ok(None) => {}
            Ok(Some(mut became)) => {
                read.rewritten.insert(at);
                let first = became.remove(0);
                read.trees[at] = first;
                if !became.is_empty() {
                    read.more.insert(at, became);
                }
            }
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
        Syntax::Map(entries) if entries.iter().all(|(key, _)| field(key).is_some()) => {
            let mut members = BTreeMap::new();
            for (key, member) in entries {
                let name = field(key).unwrap_or_default().to_string();
                let (member, optional) = match option(member) {
                    Some(inner) => (inner, true),
                    None => (member, false),
                };
                let kind = scalar(member).map_err(|_| {
                    Error::Unsupported(format!(
                        "the member `:{name}` typed {member}: a member of a record is typed \
                         `text`, `entity`, `boolean`, a number, `keyword`, `any` or an enum, \
                         `[:todo :done]`"
                    ))
                })?;
                members.insert(name, Member { kind, optional });
            }
            Ok(Kind::Record(members))
        }
        Syntax::Map(_) => Err(Error::Unsupported(format!(
            "the keyed collection {written}: a value typed by a collection of entries, \
             `{{text entity}}`, is a later step"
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
             `integer`, `float`, `keyword`, `any`, an enum `[:todo :done]` or a record \
             `{{:title text}}`"
        ))),
    }
}

/// The field name a key of a map is: `:title`, read as the name
/// `title`, or the label itself. A type word, `text`, is a name too, and
/// tells a keyed collection, `{text entity}`, only by being one.
fn field(key: &Syntax) -> Option<&str> {
    match key {
        Syntax::Reference(name)
            if !name.contains(['/', '.'])
                && name != "keyword"
                && name != "any"
                && !TYPES.contains(&name.as_str()) =>
        {
            Some(name)
        }
        other => other.as_label(),
    }
}

/// What `(option x)` holds.
fn option(written: &Syntax) -> Option<&Syntax> {
    match written {
        Syntax::Application(operator, operand)
            if matches!(&**operator, Syntax::Reference(word) if word == "option")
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

/// Whether any part of `tree` is written as a fact.
fn uses_facts(tree: &Syntax) -> bool {
    if is_fact(tree) {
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

/// `tree` in the older spelling, as one tree or several, or `None` where
/// it does not use the agreed one.
fn rewrite(
    tree: &Syntax,
    claims: &BTreeMap<String, Claim>,
) -> Result<Option<Vec<Syntax>>, Refusal> {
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
        let lines = lines(tree, &Path::new(), claims, true)?;
        return Ok(Some(
            lines
                .into_iter()
                .map(|line| apply("assert", vec![line]))
                .collect(),
        ));
    }
    let operand = tree.operand().cloned().unwrap_or_default();
    match tree.applies() {
        Some(word @ ("assert" | "retract")) => {
            let Some(head) = operand.items.first() else {
                return Ok(None);
            };
            let heads = if is_fact(head) {
                lines(head, &[Segment::Item(0)].to_vec(), claims, true)?
            } else {
                vec![head.clone()]
            };
            let premises = premises(&operand.items, 1, &Path::new(), claims, is_fact(head))?;
            // A head in the agreed spelling with premises after it is a
            // rule, as the guide has it: whenever the premises hold, the
            // head is written. In the older spelling it is a write made
            // once, at the top level, and stays so.
            if is_fact(head) && !premises.is_empty() {
                let heads = heads
                    .into_iter()
                    .map(|head| apply(word, vec![head]))
                    .collect();
                return Ok(Some(ruled("rule", heads, &operand, premises)));
            }
            Ok(Some(ruled(word, heads, &operand, premises)))
        }
        Some("rule") => {
            let Some(head) = operand.items.first() else {
                return Ok(None);
            };
            let fact_head = is_fact(head);
            // `(assert fact)`, `(retract fact)`, `(report fact)` or the
            // fact itself, derived.
            let heads = match head {
                _ if fact_head => lines(head, &vec![Segment::Item(0)], claims, false)?,
                Syntax::Application(operator, inner)
                    if matches!(head.applies(), Some("assert" | "retract"))
                        && inner.items.len() == 1
                        && is_fact(&inner.items[0]) =>
                {
                    lines(
                        &inner.items[0],
                        &vec![Segment::Item(0), Segment::Item(0)],
                        claims,
                        true,
                    )?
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
            let premises = premises(&operand.items, 1, &Path::new(), claims, fact_head)?;
            Ok(Some(ruled("rule", heads, &operand, premises)))
        }
        Some("select" | "concept") => {
            let word = tree.applies().unwrap_or_default().to_string();
            let from = usize::from(word == "concept");
            let mut items = operand.items[..from.min(operand.items.len())].to_vec();
            let mut read = premises(&operand.items, from, &Path::new(), claims, false)?;
            // A select reports its first part. A fact of several
            // relations asked on its own reports its first relation and
            // reads them all.
            if word == "select"
                && operand.items.len() == 1
                && read.len() > 1
                && let Some(first) = read.first().cloned()
            {
                read.insert(0, first);
            }
            items.extend(read);
            Ok(Some(vec![Syntax::Application(
                Box::new(Syntax::Reference(word)),
                Parameters {
                    items,
                    terms: operand.terms.clone(),
                },
            )]))
        }
        Some("query") => {
            if operand.items.first().is_some_and(is_fact) {
                return Err((
                    vec![Segment::Item(0)],
                    Error::Unsupported(format!(
                        "(query {}): a query named in the spelling of a fact, \
                         `(?s :relation value)`, is a later step",
                        operand.items[0]
                    )),
                ));
            }
            let mut items = operand.items[..1.min(operand.items.len())].to_vec();
            items.extend(premises(&operand.items, 1, &Path::new(), claims, false)?);
            Ok(Some(vec![Syntax::Application(
                Box::new(Syntax::Reference("query".into())),
                Parameters {
                    items,
                    terms: operand.terms.clone(),
                },
            )]))
        }
        // Anything else is left as written: what reads it says what it
        // makes of a fact in it.
        _ => Ok(None),
    }
}

/// A rule `word` for each of `heads`, over `premises`.
fn ruled(
    word: &str,
    heads: Vec<Syntax>,
    operand: &Parameters,
    premises: Vec<Syntax>,
) -> Vec<Syntax> {
    heads
        .into_iter()
        .map(|head| {
            let mut items = vec![head];
            items.extend(premises.iter().cloned());
            Syntax::Application(
                Box::new(Syntax::Reference(word.to_string())),
                Parameters {
                    items,
                    terms: operand.terms.clone(),
                },
            )
        })
        .collect()
}

/// The premises among `items` from `from`, each fact a line a relation.
/// Where `attributes` is so, the pairs of a keyword and a value written
/// right after the head, `:name :todo/add`, are facts about the
/// definition and not premises, and are left out: storing them is a
/// later step.
fn premises(
    items: &[Syntax],
    from: usize,
    base: &Path,
    claims: &BTreeMap<String, Claim>,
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
            read.extend(lines(item, &path, claims, false)?);
        } else if item.applies() == Some("unless")
            && let Some(operand) = item.operand()
        {
            let inner = premises(&operand.items, 0, &path, claims, false)?;
            read.push(Syntax::Application(
                Box::new(Syntax::Reference("unless".into())),
                Parameters {
                    items: inner,
                    terms: operand.terms.clone(),
                },
            ));
        } else {
            read.push(item.clone());
        }
    }
    Ok(read)
}

/// The lines of the older spelling `fact` is, one a relation, and one a
/// member of a record. `write` says the fact is written, where a record
/// names every member not typed `(option …)`.
fn lines(
    fact: &Syntax,
    path: &Path,
    claims: &BTreeMap<String, Claim>,
    write: bool,
) -> Result<Vec<Syntax>, Refusal> {
    let Syntax::Application(subject, operand) = fact else {
        return Ok(vec![fact.clone()]);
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
    let mut lines = Vec::new();
    for (pair, written) in operand.items.chunks(2).enumerate() {
        let [relation, value] = written else {
            continue;
        };
        let Some(name) = relation.as_label() else {
            return Err((
                at(2 * pair),
                Error::Unsupported(format!(
                    "{fact} names its relation by {relation}: a relation named by a variable is \
                     a later step"
                )),
            ));
        };
        let claim = claims
            .get(name)
            .ok_or_else(|| (at(2 * pair), Error::Undeclared(format!(":{name}"))))?;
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
                lines.push(line(&claim.the, subject, value, kind.as_ref(), claim))
            }
            Kind::Record(members) => {
                let Syntax::Map(entries) = value else {
                    return Err((
                        at(2 * pair + 1),
                        Error::Unsupported(format!(
                            "{fact} gives `:{name}` {value}: a record is read and written by its \
                             members, `{{:title ?title}}`; a record bound whole is a later step"
                        )),
                    ));
                };
                let mut named = BTreeSet::new();
                for (key, member_value) in entries {
                    let member = field(key)
                        .and_then(|label| members.get(label).map(|member| (label, member)));
                    let Some((label, member)) = member else {
                        return Err((
                            at(2 * pair + 1),
                            Error::Refused(format!(
                                "{fact} gives `:{name}` the member :{}, and {} declares {}",
                                field(key).map_or_else(|| key.to_string(), str::to_string),
                                claim.form,
                                members
                                    .keys()
                                    .map(|member| format!("`:{member}`"))
                                    .collect::<Vec<_>>()
                                    .join(", ")
                            )),
                        ));
                    };
                    named.insert(label.to_string());
                    let attribute = member_attribute(&claim.the, label);
                    lines.push(line(
                        &attribute,
                        subject,
                        member_value,
                        member.kind.as_ref(),
                        claim,
                    ));
                }
                if write
                    && let Some(missing) = members
                        .iter()
                        .find(|(label, member)| !member.optional && !named.contains(*label))
                {
                    return Err((
                        at(2 * pair + 1),
                        Error::Refused(format!(
                            "{fact} writes `:{name}` with no `:{}`, and only a member typed \
                             `(option …)` may be left out",
                            missing.0
                        )),
                    ));
                }
            }
        }
    }
    Ok(lines)
}

/// The attribute the member `member` of a record kept under `the` is kept
/// under: `app.todo/create` and `title` give `app.todo.create/title`.
fn member_attribute(the: &str, member: &str) -> String {
    let (domain, name) = the.split_once('/').unwrap_or((the, ""));
    format!("{domain}.{name}/{member}")
}

/// The line of the older spelling for one relation of a fact.
fn line(
    attribute: &str,
    subject: &Syntax,
    value: &Syntax,
    kind: Option<&Syntax>,
    claim: &Claim,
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
    Syntax::Application(
        Box::new(Syntax::Reference(attribute.to_string())),
        Parameters {
            items: vec![subject.clone()],
            terms,
        },
    )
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
    Syntax::Application(
        Box::new(Syntax::Reference(name.to_string())),
        Parameters {
            items,
            ..Parameters::default()
        },
    )
}
