//! The canonical spelling of a rule.
//!
//! Two authors writing the same rule name its variables differently,
//! including the head's fields, and list its premises in a different
//! order. A rule's identity is a hash of the rule, and everything
//! keyed by that identity (the entity its facts are stored under, the
//! plan cache, the body memo) should treat those two spellings as one
//! rule. So a rule compiles with a canonical spelling beside the one
//! it was given: every variable but `this` is renamed by a labeling
//! that depends only on the rule's structure, the head's fields are
//! re-keyed by the same labeling, and the premises are sorted by their
//! encoding under it.
//!
//! The head's fields are variables like any other: a field name is
//! only what ties a body variable to an attribute, and a concept's
//! identity already ignores it. A premise's fields are the same: the
//! identity reads each concept premise with its fields named by what
//! they read, in the order of their encoding, rather than as the author
//! named them. What pins a head variable is the
//! attribute it derives, which the labeling sees as one more place
//! the variable occurs. `this` is the entity slot of every head triple
//! and stays `this`.
//!
//! The labeling is colour refinement followed by individualisation:
//! each variable starts with a colour summarising where it occurs
//! (which premise shape, under which parameter), and the colours are
//! refined by the colours of the variables each occurrence sits
//! beside until the partition stops splitting. Variables that still
//! share a colour are interchangeable as far as refinement can tell;
//! each is tried first in turn, refined again, and the spelling with
//! the smallest encoding wins. The search is exhaustive up to a bound
//! on its leaves, so the result is the same for every spelling of a
//! rule within that bound, and deterministic for a given spelling
//! beyond it.
//!
//! The rule evaluates under a working spelling that keeps the head's
//! field names as given, since a caller's query binds the head by
//! those names, and renames only the body's locals. Its premises are
//! the ones the canonical spelling is made from: layer slots read one
//! each, repeats dropped and variables used once blanked, so the rule
//! that runs is the rule its identity names and its body stores. Its
//! identity hashes the canonical spelling.

use std::borrow::Cow;
use std::cell::OnceCell;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::convert::Infallible;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::iter;
use std::mem;
use std::slice::from_ref;

use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::attribute::The;
use crate::concept::descriptor::{ConceptDescriptor, ConceptFieldDescriptor};
use crate::concept::query::ConceptQuery;
use crate::constraint::{Constraint, Equality};
use crate::corpus::Value;
use crate::error::TypeError;
use crate::negation::Negation;
use crate::parameters::Parameters;
use crate::pattern::{self, Pattern};
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::proposition::shaped::Shaped;
use crate::reduce::ReduceSpec;
use crate::rule::deductive::rename::{
    Rename, blank_premises, rename_premises, rename_term, variables,
};
use crate::rule::reference;
use crate::rule::write::{Polarity, Write, Writes};
use crate::term::Term;
use crate::types::Any;
use crate::{Entity, Environment};

/// The most spellings the tie-breaking search tells apart among its
/// leaves. A rule whose leaves spell more ways has no canonical
/// labelling the search gives: every spelling of it finds as many.
pub const SEARCH_BOUND: usize = 1024;

/// The placeholder every variable is renamed to when a premise's
/// shape is taken, so the shape says where variables occur but not
/// which.
const HOLE: &str = "?";

/// What canonical names start with.
const PREFIX: &str = "~";

/// A rule respelled.
#[derive(Debug, Clone)]
pub(crate) struct Canonical {
    /// The working spelling: the premises the canonical spelling is made
    /// from, in their given order, with the body's locals renamed and the
    /// head's field names kept.
    pub premises: Vec<Premise>,
    /// The reduce clause under the working spelling, keyed by the
    /// given head field, in head-field order.
    pub reduce: Vec<(String, ReduceSpec)>,
    /// The canonical spelling, which the identity hashes.
    pub identity: Identity,
    /// The labelling the canonical spelling was made by: each variable
    /// as given, to its name in the identity. What a rule's source map
    /// is read from ([`SourceMap::of_labels`](crate::rule::source::SourceMap::of_labels)).
    pub labels: Rename,
}

/// A rule in its canonical spelling.
///
/// A rule's head is its set of writes, renamed and sorted, and the
/// identity hashes them (see [`canonicalize_writes`]). A rule folding a
/// relation (an engine's selecting rule, which no author writes) keeps
/// the concept it concludes and its folds, and has no writes.
#[derive(Debug, Clone, PartialEq)]
pub struct Identity {
    /// The writes, renamed, each list sorted by its encoding; `None` for
    /// a folding rule.
    pub writes: Option<Writes>,
    /// A folding rule's head, its fields re-keyed by the labeling; `None`
    /// for a rule whose head is its writes.
    pub conclusion: Option<ConceptDescriptor>,
    /// The premises renamed and sorted.
    pub premises: Vec<Premise>,
    /// The reduce clause re-keyed and renamed, in canonical field
    /// order.
    pub reduce: Vec<(String, ReduceSpec)>,
    /// The relations the rule reads that only a rule derives, sorted and
    /// each once: while no rule a branch holds derives one of them, the
    /// rule is set aside there (see
    /// [`DeductiveRule::needing`](crate::DeductiveRule::needing)). Empty
    /// for nearly every rule.
    pub needs: Vec<String>,
    /// The attribute that triggers an inductive rule, where its writer
    /// says ([`Label`]): part of what it is, so one body fired by two
    /// attributes is two rules.
    pub label: Label,
}

/// What an inductive rule written as an effect fires on, `trigger`. It is not set for a rule written without one, whose
/// identity is what it was. What an effect is called is no part of it: a
/// name is a fact beside the rule, `dialog.meta/name`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Label {
    /// What the rule fires on.
    pub trigger: Option<Trigger>,
}

/// The relations an effect fires on, each by its name, `domain/name`: one or
/// several, sorted. It fires when all its premises match and a fact of one of
/// these is new to the round, whichever that is.
///
/// One alone is written as its name, in a rule's stored body and in its
/// identity, and several as the list of them, so an effect that fires on one
/// is the rule it was while a trigger was one name.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Trigger(BTreeSet<String>);

impl Trigger {
    /// The trigger of `relations`, or `None` where there is none.
    pub fn new(relations: impl IntoIterator<Item = String>) -> Option<Self> {
        let relations: BTreeSet<String> = relations.into_iter().collect();
        (!relations.is_empty()).then_some(Trigger(relations))
    }

    /// The relations' names, sorted.
    pub fn relations(&self) -> impl Iterator<Item = &str> {
        self.0.iter().map(String::as_str)
    }

    /// Whether `relation` is one of them.
    pub fn contains(&self, relation: &str) -> bool {
        self.0.contains(relation)
    }

    /// The relation, where it is one alone.
    pub fn alone(&self) -> Option<&str> {
        match self.0.len() {
            1 => self.relations().next(),
            _ => None,
        }
    }
}

impl From<&str> for Trigger {
    fn from(relation: &str) -> Self {
        Trigger(BTreeSet::from([relation.to_string()]))
    }
}

impl From<String> for Trigger {
    fn from(relation: String) -> Self {
        Trigger(BTreeSet::from([relation]))
    }
}

impl Serialize for Trigger {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.alone() {
            Some(relation) => relation.serialize(serializer),
            None => self.0.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for Trigger {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Written {
            One(String),
            Several(Vec<String>),
        }
        let relations = match Written::deserialize(deserializer)? {
            Written::One(relation) => return Ok(relation.into()),
            Written::Several(relations) => relations,
        };
        Trigger::new(relations).ok_or_else(|| D::Error::custom("a trigger names a relation"))
    }
}

impl Label {
    /// Whether the rule is written with no trigger.
    pub fn is_empty(&self) -> bool {
        self.trigger.is_none()
    }
}

/// One place a variable may occur: a premise, a reduce entry or a
/// head field, with the variables it names under their keys.
///
/// It is what [`labelling`] reads. Anything that names variables apart
/// from their spelling may give it atoms of its own, as the notation's
/// stored definitions do.
#[derive(Debug, Clone)]
pub struct Atom {
    /// The atom with every variable replaced by the hole, encoded.
    pub shape: Vec<u8>,
    /// The variables it names, by key, in key order.
    pub slots: Vec<(String, String)>,
}

/// What the labeling works over: the rule's parts, the variables to
/// label, and the head's fields with their key operands.
struct Rule<'a> {
    conclusion: &'a ConceptDescriptor,
    premises: &'a [Premise],
    reduce: &'a [(String, ReduceSpec)],
    /// Every variable the labeling names, in name order.
    locals: Vec<String>,
    /// Each head field's variable, with its key operand when the
    /// field is a keyed collection.
    fields: Vec<(String, Option<String>)>,
    atoms: Vec<Atom>,
    /// For each premise, the classes of the names it was re-keyed to
    /// when two of them share one (see [`rekey`]); none past the last
    /// such premise, and empty when there is none.
    classes: Vec<Option<Rename>>,
}

/// Refuses a head field named `this`: the entity is `this` in every rule
/// and is never renamed, so a field of that name would be the entity.
/// Asked by [`canonicalize`], and as a rule compiles whose spelling is
/// deferred, so such a rule is refused as every other is.
pub(crate) fn reserved(conclusion: &ConceptDescriptor) -> Result<(), TypeError> {
    match conclusion.with().keys().find(|name| *name == "this") {
        Some(field) => Err(TypeError::ReservedField {
            field: field.to_string(),
        }),
        None => Ok(()),
    }
}

/// Refuses a premise applying a concept, or one whose field conforms to
/// one at any depth, with a field that has the name of another of its
/// parameters: `this`, its entity, or the key of a collection field beside
/// it. Both are bound under one name, so the premise joins the two, and a
/// stored body, which names a field by its place, has no way to say so: it
/// would answer otherwise once read back. Of several, the one named is the
/// least.
pub(crate) fn reserved_in_premises(premises: &[Premise]) -> Result<(), TypeError> {
    fn collect<'c>(concept: &'c ConceptDescriptor, found: &mut BTreeSet<&'c str>) {
        for (name, field) in concept.with().iter() {
            if name == "this" {
                found.insert(name);
            }
            if let The::Collection { .. } = field.the() {
                let key = concept
                    .with()
                    .keys()
                    .find(|other| The::is_key_operand(other, name));
                found.extend(key);
            }
            if let Some(target) = field.conforms() {
                collect(target, found);
            }
        }
    }
    let mut found = BTreeSet::new();
    for premise in premises {
        if let Premise::Assert(Proposition::Concept(query))
        | Premise::Unless(Negation(Proposition::Concept(query))) = premise
        {
            collect(&query.predicate, &mut found);
        }
    }
    match found.pop_first() {
        Some(field) => Err(TypeError::ReservedField {
            field: field.to_string(),
        }),
        None => Ok(()),
    }
}

/// The canonical spelling of a rule concluding `conclusion` from
/// `premises` and `reduce`. Every premise a rule compiles with has a
/// wire form, a direct attribute read included (`rule::invariants` pins
/// it over every position and kind), so a premise without one is refused
/// rather than leaving the rule without a spelling.
pub(crate) fn canonicalize(
    conclusion: &ConceptDescriptor,
    premises: &[Premise],
    reduce: &[(String, ReduceSpec)],
) -> Result<Canonical, TypeError> {
    reserved(conclusion)?;
    let premises = &*self::oriented(premises, true)?;
    // The identity reads every layer slot as one of its own (see
    // [`unjoined`]), and so does the working spelling.
    let unjoined = self::unjoined(premises)?;
    let unjoined = match unjoined {
        Some(premises) => Some(narrowed(premises)),
        None if premises.iter().any(blank_in_layer) => Some(narrowed(premises.to_vec())),
        None => None,
    };
    let read = unjoined.as_deref().unwrap_or(premises);
    // A body variable used once matches what a blank matches and binds
    // nothing anything else reads, so it is spelled as one. A premise
    // written twice is the premise once: a rule is the conjunction of
    // its premises, and repeating one changes nothing it matches, but
    // counted twice it occurs twice where the labelling looks and can
    // tell apart variables nothing else does. Two premises that differ
    // only in a variable each uses once, or in how a layer slot is
    // spelled, are one premise once spelled so. Dropping a repeat can
    // leave a variable used once, so the two go on until neither
    // changes anything. Most rules have neither, and keep their
    // premises and their variables as given.
    let mut respelled: Option<Vec<Premise>> = None;
    let named = loop {
        let current = respelled.as_deref().unwrap_or(read);
        let named = variables(current);
        let mut once = once_used(conclusion, current, reduce, &named);
        let layers = layers_read(current);
        once.retain(|name| !layers.contains(name.as_str()));
        if once.is_empty() && !repeats(current)? {
            break named;
        }
        // An optional field a blank now stands for reads present or
        // absent, so it is dropped, as compiling drops one (see
        // `ConceptQuery::narrowed_by`): a body that kept it would read
        // back as another rule.
        let next = distinct(narrowed(blank_premises(current, &once)?))?;
        // Past the first pass, one that drops no premise and no variable
        // changes nothing: a variable used once that no blank stands for
        // (one a layer is read in, say) stays as it is.
        let settled =
            respelled.is_some() && next.len() == current.len() && variables(&next) == named;
        respelled = Some(next);
        if settled {
            break named;
        }
    };
    // The rule runs these premises, the ones its identity reads and its
    // body stores, so what runs cannot differ from what is stored.
    let premises = respelled.as_deref().unwrap_or(read);
    let fields: Vec<(String, Option<String>)> = conclusion
        .with()
        .iter()
        .map(|(name, field)| {
            let key = match field.the() {
                The::Relation(_) => None,
                The::Collection { .. } => Some(The::key_operand(name)),
            };
            (name.to_string(), key)
        })
        .collect();

    let mut locals: BTreeSet<String> = named;
    for (_, spec) in reduce {
        if let Some(name) = spec.of.name() {
            locals.insert(name.to_string());
        }
    }
    for (name, key) in &fields {
        locals.insert(name.clone());
        if let Some(key) = key {
            locals.insert(key.clone());
        }
    }
    locals.remove("this");
    let locals: Vec<String> = locals.into_iter().collect();
    let holes: Rename = locals
        .iter()
        .map(|name| (name.clone(), HOLE.to_string()))
        .collect();

    // The identity reads the premises with their concepts' fields named
    // by what they read, and without descriptions, which are not part of
    // any identity and so must not decide the labeling either; the
    // working spelling keeps the given names and descriptions.
    let mut unnamed: Vec<Premise> = Vec::with_capacity(premises.len());
    // Left empty, and so never allocated, unless a premise has fields or
    // slots only their variables tell apart, which most rules have not.
    let mut classes: Vec<Option<Rename>> = Vec::new();
    for (at, premise) in premises.iter().enumerate() {
        let (premise, named) = self::unnamed(&unsaid(premise)?, &holes)?;
        unnamed.push(premise);
        if let Some(named) = tied(named) {
            classes.resize(at, None);
            classes.push(Some(named));
        }
    }
    let premises = unnamed.as_slice();
    let plain = unsaid_concept(conclusion)?;
    let conclusion = &plain;

    let mut atoms = Vec::with_capacity(premises.len() + reduce.len() + fields.len());
    let holed = rename_premises(premises, &holes)?;
    for (at, (premise, shape)) in premises.iter().zip(&holed).enumerate() {
        let classes = classes.get(at).and_then(Option::as_ref);
        let shape = encode_premise(shape).ok_or_else(|| TypeError::TypeInference {
            reason: format!("a premise with no wire form: {premise}"),
        })?;
        // A variable inside a map or a list of terms occurs
        // in the premise as any other does, at its place in the
        // pattern.
        let parameters = premise.parameters();
        let mut slots = if parameters.has_shapes() {
            let addressed = parameters.addressed();
            slots(addressed.iter().map(|(key, term)| (key, *term)), &locals)
        } else {
            slots(parameters.iter(), &locals)
        };
        if let Some(classes) = classes {
            class_slots(&mut slots, classes);
        }
        if interchangeable(premise, true)? {
            one_side(&mut slots);
        }
        atoms.push(Atom { shape, slots });
    }
    for (field, spec) in reduce {
        let shape = encode(&(
            "reduce",
            ReduceSpec {
                apply: spec.apply,
                of: rename_term(&spec.of, &holes),
                listed: spec.listed.clone(),
                by: spec.by.as_ref().map(|by| rename_term(by, &holes)),
                with: renamed_with(spec, &holes)?,
                fits: spec.fits.clone(),
            },
        ))?;
        let mut terms = vec![
            ("of".to_string(), spec.of.clone()),
            ("field".to_string(), Term::<Any>::var(field)),
        ];
        if let Some(by) = &spec.by {
            terms.push(("by".to_string(), by.clone()));
        }
        terms.extend(
            spec.with
                .iter()
                .map(|with| ("with".to_string(), with.clone())),
        );
        atoms.push(Atom {
            shape,
            slots: slots(terms.iter().map(|(key, term)| (key, term)), &locals),
        });
    }
    for ((name, key), (_, field)) in fields.iter().zip(conclusion.with().iter()) {
        // A variable layer the field writes into is one more place its
        // variable occurs, held out of the shape as every variable is.
        let layer = head_layer(field);
        let shape = match layer {
            Some(_) => encode(&("head", field.in_layer(Term::var(HOLE))))?,
            None => encode(&("head", field))?,
        };
        let mut terms = vec![("is".to_string(), Term::<Any>::var(name))];
        if let Some(key) = key {
            terms.push(("key".to_string(), Term::<Any>::var(key)));
        }
        if let Some(layer) = layer {
            terms.push(("in".to_string(), Term::<Any>::var(layer)));
        }
        atoms.push(Atom {
            shape,
            slots: slots(terms.iter().map(|(key, term)| (key, term)), &locals),
        });
    }

    let rule = Rule {
        conclusion,
        premises,
        reduce,
        locals,
        fields,
        atoms,
        classes,
    };
    let names = label(&rule)?;
    let (_, identity) = spell(&rule, &names)?;

    // The working spelling renames the locals the head does not bind,
    // under a prefix none of the head's names could be mistaken for. A
    // head field's variable layer is read by its name as the head is
    // written, so it is kept too.
    let layers: Vec<String> = rule
        .conclusion
        .with()
        .iter()
        .filter_map(|(_, field)| head_layer(field).map(str::to_string))
        .collect();
    let heads: BTreeSet<&String> = rule
        .fields
        .iter()
        .flat_map(|(name, key)| iter::once(name).chain(key.iter()))
        .chain(layers.iter())
        .collect();
    let mut prefix = String::from(PREFIX);
    while heads.iter().any(|name| {
        name.starts_with(&prefix) && name[prefix.len()..].bytes().all(|b| b.is_ascii_digit())
    }) {
        prefix.push_str(PREFIX);
    }
    let working: Rename = names
        .iter()
        .filter(|(from, _)| !heads.contains(from))
        .map(|(from, to)| (from.clone(), format!("{prefix}{}", &to[PREFIX.len()..])))
        .collect();
    let premises = rename_premises(respelled.as_deref().unwrap_or(read), &working)?;
    let reduce = rule
        .reduce
        .iter()
        .map(|(field, spec)| {
            Ok((
                field.clone(),
                ReduceSpec {
                    apply: spec.apply,
                    of: rename_term(&spec.of, &working),
                    listed: spec.listed.clone(),
                    by: spec.by.as_ref().map(|by| rename_term(by, &working)),
                    with: renamed_with(spec, &working)?,
                    fits: spec.fits.clone(),
                },
            ))
        })
        .collect::<Result<_, TypeError>>()?;
    Ok(Canonical {
        premises,
        reduce,
        identity,
        labels: names,
    })
}

/// The canonical spelling of a rule making `writes` from `premises`.
///
/// Every variable is labelled, the entities of the writes as any other,
/// with one exception: the one entity of a concept's head (every write
/// about one variable, see [`Writes::subject`]) is named `this` before it
/// gets here and keeps that name, as it always had. Structure alone tells
/// it apart, so the name is canonical, and it keeps the stored spelling
/// of every rule written against a concept close to what it was. A head
/// writing about several entities names every variable `~N`. Each write
/// is one more atom
/// the labelling reads, its shape the write with its terms holed and
/// its slots the entity, value, key and layer it names. The writes are
/// a set: each list is sorted by its encoding under the labelling, and
/// a write given twice is one write, so the order they were given in is
/// no part of the identity.
///
/// The working spelling keeps every variable the writes name as it was
/// given, since an evaluation reads the head by those names, and renames
/// the body's other locals.
pub(crate) fn canonicalize_writes(
    writes: &Writes,
    premises: &[Premise],
) -> Result<Canonical, TypeError> {
    respell(writes, premises, Keyed::Identity).map(|(_, canonical)| canonical)
}

/// The canonical spelling of a deductive rule making `writes` from
/// `premises`, encoded with each premise as it answers ([`Keyed::Exactly`]).
pub(crate) fn exact_writes(writes: &Writes, premises: &[Premise]) -> Result<Vec<u8>, TypeError> {
    respell(writes, premises, Keyed::Exactly).map(|(encoded, _)| encoded)
}

/// What a premise is told apart by as a set of writes is labelled and
/// spelled.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Keyed {
    /// As a rule's identity tells it: a number is the value it is.
    Identity,
    /// As it answers: a number constant of one type is not the same as
    /// one of another, and the sides of an equality are a set. Two
    /// premises an identity holds as one are two here, so no order they
    /// were given in is left for the spelling to keep.
    Exactly,
}

/// [`canonicalize_writes`], with each premise told apart as `keyed` says,
/// beside the encoding the labelling chose the spelling by.
fn respell(
    writes: &Writes,
    premises: &[Premise],
    keyed: Keyed,
) -> Result<(Vec<u8>, Canonical), TypeError> {
    let in_head: BTreeSet<&str> = writes
        .iter()
        .flat_map(|(_, write)| write.variables())
        .collect();
    // The one entity of a concept's head is named `this` before it gets
    // here, and keeps the name.
    let subject = writes.subject().map(String::from);
    let this = subject.as_deref() == Some("this");
    let premises = &*self::oriented(premises, this)?;
    // The identity reads every layer slot as one of its own (see
    // [`unjoined`]), and so does the working spelling; a layered field
    // bound to a blank is left out, as `canonicalize` leaves it.
    let unjoined = match self::unjoined(premises)? {
        Some(premises) => Some(narrowed(premises)),
        None if premises.iter().any(blank_in_layer) => Some(narrowed(premises.to_vec())),
        None => None,
    };
    let read = unjoined.as_deref().unwrap_or(premises);
    // A body variable used once, and named by no write, is spelled as a
    // blank, and a premise written twice is the premise once, as
    // `canonicalize` spells them: dropping a repeat can leave a variable
    // used once, so the two go on until neither changes anything. Most
    // rules have neither, and keep their premises as given.
    let mut respelled: Option<Vec<Premise>> = None;
    let named = loop {
        let current = respelled.as_deref().unwrap_or(read);
        let named = variables(current);
        let layers = layers_read(current);
        let kept = |name: &str| in_head.contains(name) || layers.contains(name);
        let once: BTreeSet<String> = once_used_by(current, &named)
            .into_iter()
            .filter(|name| !kept(name))
            .collect();
        if once.is_empty() && !repeats(current)? {
            break named;
        }
        // An optional field a blank now stands for is dropped, as
        // `canonicalize` drops it.
        let blanked = blank_premises(current, &once)?;
        let next = distinct(narrowed(blanked))?;
        // Past the first pass, one that drops no premise and no variable
        // changes nothing.
        let settled =
            respelled.is_some() && next.len() == current.len() && variables(&next) == named;
        respelled = Some(next);
        if settled {
            break named;
        }
    };
    // The rule runs these premises, the ones its identity reads and its
    // body stores, so what runs cannot differ from what is stored.
    let premises = respelled.as_deref().unwrap_or(read);
    let mut locals: BTreeSet<String> = named;
    locals.extend(in_head.iter().map(|name| name.to_string()));
    // The one entity of a concept's head is already named `this` (see
    // `compile_writes`), and structure tells it apart from every other
    // variable: it keeps its name and is not labelled, which spares the
    // labelling a variable that occurs in nearly every premise.
    if this {
        locals.remove("this");
    }
    let locals: Vec<String> = locals.into_iter().collect();
    let holes: Rename = locals
        .iter()
        .map(|name| (name.clone(), HOLE.to_string()))
        .collect();

    let given = premises;
    let mut unnamed: Vec<Premise> = Vec::with_capacity(premises.len());
    // Left empty, as in `canonicalize`, unless a premise has fields or
    // slots only their variables tell apart.
    let mut classes: Vec<Option<Rename>> = Vec::new();
    for (at, premise) in premises.iter().enumerate() {
        let (premise, named) = self::unnamed(&unsaid(premise)?, &holes)?;
        unnamed.push(premise);
        if let Some(named) = tied(named) {
            classes.resize(at, None);
            classes.push(Some(named));
        }
    }
    let premises = unnamed.as_slice();
    // Descriptions are no part of an identity; most heads hold none.
    let described = writes
        .iter()
        .any(|(_, write)| !write.attribute.description().is_empty());
    let plain: Cow<'_, Writes> = if described {
        Cow::Owned(writes.without_descriptions())
    } else {
        Cow::Borrowed(writes)
    };

    let mut atoms = Vec::with_capacity(premises.len() + plain.len());
    let holed = rename_premises(premises, &holes)?;
    for (at, (premise, shape)) in premises.iter().zip(&holed).enumerate() {
        let shape = keyed
            .premise(shape)
            .ok_or_else(|| TypeError::TypeInference {
                reason: format!("a premise with no wire form: {premise}"),
            })?;
        let parameters = premise.parameters();
        let mut slots = if parameters.has_shapes() {
            let addressed = parameters.addressed();
            slots(addressed.iter().map(|(key, term)| (key, *term)), &locals)
        } else {
            slots(parameters.iter(), &locals)
        };
        if let Some(classes) = classes.get(at).and_then(Option::as_ref) {
            class_slots(&mut slots, classes);
        }
        if (keyed == Keyed::Exactly && sides(premise).is_some()) || interchangeable(premise, this)?
        {
            one_side(&mut slots);
        }
        atoms.push(Atom { shape, slots });
    }
    let attributes: Vec<Vec<u8>> = plain
        .iter()
        .map(|(_, write)| attribute_key(write))
        .collect::<Result<_, TypeError>>()?;
    let holed_writes = plain.map_terms(|term| rename_term(term, &holes));
    for (((polarity, write), (_, holed)), attribute) in
        plain.iter().zip(holed_writes.iter()).zip(&attributes)
    {
        let shape = write_key(polarity, attribute, holed)?;
        // A variable inside a pattern the write builds occurs at its
        // place in the pattern, as one inside a premise's does.
        let mut terms: Vec<(String, Term<Any>)> = match &write.is {
            Pattern::Term(term) => vec![
                ("of".to_string(), write.of.clone()),
                ("is".to_string(), term.clone()),
            ],
            pattern => iter::once(("of".to_string(), write.of.clone()))
                .chain(
                    pattern
                        .places()
                        .into_iter()
                        .map(|(place, term)| (format!("is.{place}"), term.clone())),
                )
                .collect(),
        };
        if let Some(key) = &write.key {
            terms.push(("key".to_string(), key.clone()));
        }
        if let Some(layer) = write.layer() {
            terms.push(("in".to_string(), layer.clone().into()));
        }
        if let Some(by) = write.fold.as_ref().and_then(|fold| fold.by.as_ref()) {
            terms.push(("by".to_string(), by.clone()));
        }
        atoms.push(Atom {
            shape,
            slots: slots(terms.iter().map(|(key, term)| (key, term)), &locals),
        });
    }

    let spell = |names: &Rename| -> Result<(Vec<u8>, Identity), TypeError> {
        spell_writes(&plain, &attributes, premises, &classes, names, keyed)
    };
    // Every variable is labelled alike, a head's entities among them. The
    // one entity a head of one subject is about (a concept's head) is the
    // only variable structure tells apart from every other, so its name is
    // fixed: `this`, the name such a head's entity always had. The others
    // are numbered in the labelling's order.
    let names = labelling(
        &locals,
        &atoms,
        |classes| {
            let mut index = 0usize;
            Ok::<_, TypeError>(
                classes
                    .iter()
                    .flatten()
                    .map(|local| {
                        if subject.as_deref() == Some(local.as_str()) {
                            return (local.clone(), "this".to_string());
                        }
                        let name = format!("{PREFIX}{index}");
                        index += 1;
                        (local.clone(), name)
                    })
                    .collect(),
            )
        },
        |names| spell(names).map(|(encoded, _)| encoded),
    )?
    .ok_or(TypeError::Unlabellable {
        bound: SEARCH_BOUND,
    })?;
    // The body stores its premises in the order of their keys: their
    // wire form, the entity of a concept's head named `this`, as the
    // bodies before writes did, so a rule read back plans its premises
    // as one read back before did, ties broken alike. The order is no
    // part of the identity, whose premises are a set.
    let (encoded, identity) = spell(&names)?;

    // The working spelling renames the locals the head does not name,
    // under a prefix none of the head's names could be mistaken for.
    let mut prefix = String::from(PREFIX);
    while in_head.iter().any(|name| {
        name.starts_with(&prefix) && name[prefix.len()..].bytes().all(|b| b.is_ascii_digit())
    }) {
        prefix.push_str(PREFIX);
    }
    let working: Rename = names
        .iter()
        .filter(|(from, _)| !in_head.contains(from.as_str()))
        .map(|(from, to)| (from.clone(), format!("{prefix}{}", &to[PREFIX.len()..])))
        .collect();
    let premises = rename_premises(given, &working)?;
    Ok((
        encoded,
        Canonical {
            premises,
            reduce: Vec::new(),
            identity,
            labels: names,
        },
    ))
}

impl Keyed {
    /// The key of `premise`: [`premise_key`], or that of the premise as
    /// it answers. An equality of two terms is keyed by the set of its
    /// sides. A premise holding a pattern is encoded by its reference,
    /// which holds a number as the value it is, so its constants are
    /// beside it, each at its address.
    fn premise(self, premise: &Premise) -> Option<Vec<u8>> {
        if self == Keyed::Identity {
            return premise_key(premise);
        }
        let mut bytes = Vec::new();
        let mut part = |part: &[u8]| {
            bytes.extend_from_slice(&(part.len() as u64).to_be_bytes());
            bytes.extend_from_slice(part);
        };
        if let Some((one, other)) = sides(premise) {
            let mut sides = [encode(one).ok()?, encode(other).ok()?];
            sides.sort();
            part(match premise {
                Premise::Assert(_) => b"==",
                Premise::Unless(_) => b"unless ==",
            });
            sides.iter().for_each(|side| part(side));
            return Some(bytes);
        }
        part(&encode_premise(premise)?);
        let parameters = premise.parameters();
        if parameters.has_shapes() {
            let mut constants = parameters
                .addressed()
                .into_iter()
                .filter(|(_, term)| matches!(term, Term::Constant(_)))
                .map(|(address, term)| Some((address, encode(term).ok()?)))
                .collect::<Option<Vec<_>>>()?;
            constants.sort();
            for (address, constant) in &constants {
                part(address.as_bytes());
                part(constant);
            }
        }
        Some(bytes)
    }
}

/// `premises` with the sides of each equality of two terms in one order,
/// whichever is written first: `(1 = ?v)` is `(?v = 1)`, one premise and
/// one rule. A variable stands before a constant. Two variables are in the
/// order of their types and then of their names, which under the names a
/// labelling gives is the order the identity spells. `this`, where it is
/// the `subject` of the rule, is a name every spelling has, so it is told
/// apart from the other variables as a constant is.
///
/// A map or a list of constants alone is a constant (see [`valued`]). An
/// equality with a map or a list that holds a variable on a side is left as
/// it is given: the identities that hold one are pinned with the pattern on
/// either side, and the notation gives it one.
///
/// Each entry of a collection a premise says half of is whole (see
/// [`whole_entries`]).
fn oriented(premises: &[Premise], subject: bool) -> Result<Cow<'_, [Premise]>, TypeError> {
    let mut turned: Option<Vec<Premise>> = None;
    for (at, premise) in premises.iter().enumerate() {
        if let Some(premise) = self::turned(premise, subject)? {
            turned.get_or_insert_with(|| premises.to_vec())[at] = premise;
        }
    }
    Ok(turned.map_or(Cow::Borrowed(premises), Cow::Owned))
}

/// [`oriented`], of premises already owned, in place.
fn orient(premises: &mut [Premise], subject: bool) -> Result<(), TypeError> {
    for premise in premises {
        if let Some(turned) = self::turned(premise, subject)? {
            *premise = turned;
        }
    }
    Ok(())
}

/// `premise` as [`oriented`] gives it, where that is not how it is
/// written: its constants values, and its sides exchanged where it is an
/// equality whose second side comes first. An entry it reads is whole (see
/// [`whole_entries`]).
fn turned(premise: &Premise, subject: bool) -> Result<Option<Premise>, TypeError> {
    if let Some(whole) = whole_entries(premise) {
        return Ok(Some(whole));
    }
    let valued = self::valued(premise);
    let exchanged = exchanged(valued.as_ref().unwrap_or(premise), subject)?;
    Ok(exchanged.or(valued))
}

/// `premise` with a blank for the key, or for the value, of each entry of a
/// collection it says the other half of alone, where it has one. A value
/// alone is read under every key, as beside a blank one, and a stored body
/// reads the entry back with the blank, so the rule is spelled with it too:
/// spelled without, the body read back as another rule (#2202). An entry it
/// says nothing of stays unsaid, as a stored body leaves it out.
fn whole_entries(premise: &Premise) -> Option<Premise> {
    let (Premise::Assert(proposition) | Premise::Unless(Negation(proposition))) = premise;
    let Proposition::Concept(query) = proposition else {
        return None;
    };
    let said = |name: &str| query.terms.contains(name) || query.terms.shape(name).is_some();
    let mut unsaid: Vec<String> = Vec::new();
    for (name, _) in query.predicate.collections() {
        let key = The::key_operand(name);
        match (said(name), said(&key)) {
            (true, false) => unsaid.push(key),
            (false, true) => unsaid.push(name.to_string()),
            _ => {}
        }
    }
    if unsaid.is_empty() {
        return None;
    }
    let mut whole = query.clone();
    for half in unsaid {
        whole.terms.insert(half, Term::blank());
    }
    let proposition = Proposition::Concept(whole);
    Some(match premise {
        Premise::Assert(_) => Premise::Assert(proposition),
        Premise::Unless(_) => Premise::Unless(Negation(proposition)),
    })
}

/// `premise` with each map or list of constants alone as the one value it
/// is, where it is an equality that holds one: `[:a 1]` and `[:a 1.0]` are
/// one. A stored body holds the value, so the rule is spelled from it too:
/// spelled from the parts, its sides were in another order, and a premise
/// written twice was not seen to be, and the body read back as another rule.
fn valued(premise: &Premise) -> Option<Premise> {
    let (Premise::Assert(proposition) | Premise::Unless(Negation(proposition))) = premise;
    let Proposition::Constraint(Constraint::Equality(equality)) = proposition else {
        return None;
    };
    let value = |side: &Pattern| match side {
        Pattern::Term(_) => None,
        composite => composite.as_value().map(Pattern::from),
    };
    let (this, is) = (value(&equality.this), value(&equality.is));
    if this.is_none() && is.is_none() {
        return None;
    }
    let proposition = Proposition::Constraint(Constraint::Equality(Equality {
        this: this.unwrap_or_else(|| equality.this.clone()),
        is: is.unwrap_or_else(|| equality.is.clone()),
    }));
    Some(match premise {
        Premise::Assert(_) => Premise::Assert(proposition),
        Premise::Unless(_) => Premise::Unless(Negation(proposition)),
    })
}

/// `premise` with its sides exchanged, where it is an equality whose
/// second side comes first (see [`oriented`]).
fn exchanged(premise: &Premise, subject: bool) -> Result<Option<Premise>, TypeError> {
    let Some((this, is)) = sides(premise) else {
        return Ok(None);
    };
    let constant = |side: &Term<Any>| matches!(side, Term::Constant(_));
    let first = match (this.name(), is.name()) {
        // The order their encodings are in, a name's length first.
        (Some(one), Some(other)) if interchangeable(premise, subject)? => {
            (one.len(), one).cmp(&(other.len(), other))
        }
        _ if constant(this) != constant(is) => constant(this).cmp(&constant(is)),
        _ => nameless(this, subject)?.cmp(&nameless(is, subject)?),
    };
    if first != Ordering::Greater {
        return Ok(None);
    }
    let proposition = Proposition::Constraint(Constraint::Equality(Equality {
        this: is.clone().into(),
        is: this.clone().into(),
    }));
    Ok(Some(match premise {
        Premise::Assert(_) => Premise::Assert(proposition),
        Premise::Unless(_) => Premise::Unless(Negation(proposition)),
    }))
}

/// Whether `premise` is an equality of two variables that only their names
/// tell apart, so that no side is the first. Two of one type are, unless
/// one is `this`, the `subject`: nothing is encoded to tell.
fn interchangeable(premise: &Premise, subject: bool) -> Result<bool, TypeError> {
    let Some((this, is)) = sides(premise) else {
        return Ok(false);
    };
    let (Some(one), Some(other)) = (this.name(), is.name()) else {
        return Ok(false);
    };
    if subject && (one == "this") != (other == "this") {
        return Ok(false);
    }
    Ok(this.kind() == is.kind() || nameless(this, subject)? == nameless(is, subject)?)
}

/// `side`, a side of an equality, encoded with its variable's name held
/// out, but for `this` where it is the `subject`.
fn nameless(side: &Term<Any>, subject: bool) -> Result<Vec<u8>, TypeError> {
    let holes: Rename = side
        .name()
        .filter(|name| !(subject && *name == "this"))
        .map(|name| (name.to_string(), HOLE.to_string()))
        .into_iter()
        .collect();
    encode(&rename_term(side, &holes))
}

/// `slots`, those of an equality, with neither side told from the other.
fn one_side(slots: &mut [(String, String)]) {
    for (key, _) in slots.iter_mut() {
        *key = "side".to_string();
    }
    slots.sort();
}

/// The two sides of `premise`, an equality of two terms.
fn sides(premise: &Premise) -> Option<(&Term<Any>, &Term<Any>)> {
    let (Premise::Assert(proposition) | Premise::Unless(Negation(proposition))) = premise;
    match proposition {
        Proposition::Constraint(Constraint::Equality(equality)) => {
            match (&equality.this, &equality.is) {
                (Pattern::Term(one), Pattern::Term(other)) => Some((one, other)),
                _ => None,
            }
        }
        _ => None,
    }
}

/// Whether `term` is a number constant: one value whatever number type
/// holds it, which its wire form tells apart.
fn numeric(term: &Term<Any>) -> bool {
    matches!(
        term,
        Term::Constant(
            Value::UnsignedInt(_) | Value::SignedInt(_) | Value::Float(_) | Value::Decimal(_)
        )
    )
}

/// A premise's key under the labelling of a set of writes: its encoding
/// ([`encode_premise`]), or, for a premise holding a number constant, its
/// polarity and its [reference](reference::proposition), which holds the
/// number as the value it is, so a natural, an integer and a float of
/// one number spell one rule and are labelled alike. Whether a premise
/// holds a number is the same for every spelling of it, so the two kinds
/// of key never order one rule two ways.
fn premise_key(premise: &Premise) -> Option<Vec<u8>> {
    let parameters = premise.parameters();
    let holds_number = if parameters.has_shapes() {
        parameters.leaves().any(numeric)
    } else {
        parameters.iter().any(|(_, term)| numeric(term))
    };
    if !holds_number {
        return encode_premise(premise);
    }
    let (tag, proposition) = match premise {
        Premise::Assert(proposition) => (4u8, proposition),
        Premise::Unless(negation) => (5u8, &negation.0),
    };
    let mut bytes = vec![tag];
    bytes.extend(reference::proposition(proposition)?.as_bytes());
    Some(bytes)
}

/// The part of a write's key its attribute gives: the attribute's
/// encoding, the same under every naming, so taken once per write.
fn attribute_key(write: &Write) -> Result<Vec<u8>, TypeError> {
    // A variable layer is a slot of the write, keyed with its terms.
    match write.layer() {
        Some(Term::Variable { .. }) => encode(&write.attribute.clone().in_layer(Term::var(HOLE))),
        _ => encode(&write.attribute),
    }
}

/// `writes` with each written once, at its first place: a head is a set of
/// facts, as a body is a set of premises (see [`distinct`]). Asked before a
/// head is read as a concept's, which one saying a fact twice is not, while
/// its stored body, which holds the fact once, is.
pub(crate) fn written_once(writes: Writes) -> Result<Writes, TypeError> {
    let shared = |list: &[Write]| {
        list.iter().enumerate().any(|(at, write)| {
            let mut earlier = list[..at].iter();
            earlier.any(|known| known.attribute.the() == write.attribute.the())
        })
    };
    if !shared(&writes.assert) && !shared(&writes.retract) {
        return Ok(writes);
    }
    let once = |polarity: Polarity, list: Vec<Write>| {
        let mut known = BTreeSet::new();
        let mut kept = Vec::with_capacity(list.len());
        for write in list {
            if known.insert(write_key(polarity, &attribute_key(&write)?, &write)?) {
                kept.push(write);
            }
        }
        Ok::<_, TypeError>(kept)
    };
    Ok(Writes {
        assert: once(Polarity::Assert, writes.assert)?,
        retract: once(Polarity::Retract, writes.retract)?,
    })
}

/// A write's key under the labelling: its polarity, its attribute's key
/// ([`attribute_key`]), whether it is optional, and each of its terms (a
/// variable by its name, a constant by its encoding, a number by its
/// reference, as a premise's key holds it by value). Each part is
/// prefixed by its length, so no two writes share a key.
fn write_key(polarity: Polarity, attribute: &[u8], write: &Write) -> Result<Vec<u8>, TypeError> {
    fn part(bytes: &mut Vec<u8>, part: &[u8]) {
        bytes.extend_from_slice(&(part.len() as u64).to_be_bytes());
        bytes.extend_from_slice(part);
    }
    fn term(bytes: &mut Vec<u8>, term: Option<&Term<Any>>) -> Result<(), TypeError> {
        match term {
            None => bytes.push(0),
            Some(Term::Variable { name: None, .. }) => bytes.push(1),
            Some(Term::Variable {
                name: Some(name), ..
            }) => {
                bytes.push(2);
                part(bytes, name.as_bytes());
            }
            Some(constant @ Term::Constant(value)) if numeric(constant) => {
                bytes.push(3);
                part(bytes, value.reference().as_bytes());
            }
            Some(Term::Constant(value)) => {
                bytes.push(4);
                part(bytes, &encode(value)?);
            }
        }
        Ok(())
    }
    let mut bytes = Vec::with_capacity(attribute.len() + 64);
    part(&mut bytes, polarity_name(polarity).as_bytes());
    part(&mut bytes, attribute);
    bytes.push(u8::from(write.optional));
    term(&mut bytes, Some(&write.of))?;
    match &write.is {
        Pattern::Term(is) => term(&mut bytes, Some(is))?,
        // A pattern by its reference, which holds each variable by its
        // name and each number as the value it is, and is one however
        // its map's entries were given.
        pattern => {
            bytes.push(5);
            let reference =
                reference::pattern_reference(pattern).ok_or_else(|| TypeError::TypeInference {
                    reason: format!("a write's pattern with no reference: {pattern}"),
                })?;
            part(&mut bytes, reference.as_bytes());
        }
    }
    term(&mut bytes, write.key.as_ref())?;
    if let Some(layer @ Term::Variable { .. }) = write.layer() {
        term(&mut bytes, Some(&Term::<Any>::from(layer.clone())))?;
    }
    // A fold, after every part a write that folds nothing has, so such
    // a write keeps the key it had.
    if let Some(fold) = &write.fold {
        bytes.push(6);
        part(&mut bytes, fold.apply.to_string().as_bytes());
        term(&mut bytes, fold.by.as_ref())?;
        // What the chosen value has to be, only where the fold says it.
        if let Some(fits) = &fold.fits {
            let reference =
                reference::pattern_reference(fits).ok_or_else(|| TypeError::TypeInference {
                    reason: format!("what a fold has to fit, with no reference: {fits}"),
                })?;
            bytes.push(7);
            part(&mut bytes, reference.as_bytes());
        }
    }
    Ok(bytes)
}

/// How a write's polarity is spelled in its atom and its reference.
pub(crate) fn polarity_name(polarity: Polarity) -> &'static str {
    match polarity {
        Polarity::Assert => "assert",
        Polarity::Retract => "retract",
    }
}

/// The writes and premises under `names`: each list of writes and the
/// premises sorted by their encoding, a write given twice kept once, and
/// the whole encoded for comparison.
fn spell_writes(
    writes: &Writes,
    attributes: &[Vec<u8>],
    premises: &[Premise],
    classes: &[Option<Rename>],
    names: &Rename,
    keyed: Keyed,
) -> Result<(Vec<u8>, Identity), TypeError> {
    let renamed = writes.map_terms(|term| rename_term(term, names));
    // `attributes` holds the retractions' keys first, as `Writes::iter`
    // lists them.
    let (retracted, asserted) = attributes.split_at(writes.retract.len());
    // Each list is sorted beside its keys rather than as pairs: pairs
    // are taken apart again by collecting them into the smaller items in
    // place, which shrinks the buffer with a reallocation, per list and
    // per spelling, and the labelling spells a rule once per candidate
    // naming.
    let sorted = |polarity: Polarity,
                  mut list: Vec<Write>,
                  attributes: &[Vec<u8>]|
     -> Result<(Vec<Vec<u8>>, Vec<Write>), TypeError> {
        let mut keys = Vec::with_capacity(list.len());
        for (write, attribute) in list.iter().zip(attributes) {
            keys.push(write_key(polarity, attribute, write)?);
        }
        sort_in_step(&mut keys, &mut list);
        dedup_in_step(&mut keys, &mut list);
        Ok((keys, list))
    };
    let subject = renamed.subject().is_some();
    let (assert_keys, assert) = sorted(Polarity::Assert, renamed.assert, asserted)?;
    let (retract_keys, retract) = sorted(Polarity::Retract, renamed.retract, retracted)?;
    let mut premises = rename_premises(premises, names)?;
    orient(&mut premises, subject)?;
    // Fields and slots only their variables told apart are told apart now
    // that the variables are named, as `spell` tells them apart.
    for (at, classes) in classes.iter().enumerate() {
        if let (Some(classes), Some(premise)) = (classes, premises.get_mut(at)) {
            *premise = rekey_premise(premise, &Term::clone, classes)?.0;
        }
    }
    let mut keys = Vec::with_capacity(premises.len());
    for premise in &premises {
        keys.push(
            keyed
                .premise(premise)
                .ok_or_else(|| TypeError::TypeInference {
                    reason: "a premise that encoded stopped encoding under other names".to_string(),
                })?,
        );
    }
    sort_in_step(&mut keys, &mut premises);
    let mut encoded = Vec::with_capacity(
        assert_keys
            .iter()
            .chain(&retract_keys)
            .chain(&keys)
            .map(|key| key.len() + 1 + size_of::<u64>())
            .sum(),
    );
    for (tag, list) in [(0u8, &assert_keys), (1u8, &retract_keys), (2u8, &keys)] {
        for key in list {
            encoded.push(tag);
            encoded.extend_from_slice(&(key.len() as u64).to_be_bytes());
            encoded.extend_from_slice(key);
        }
    }
    Ok((
        encoded,
        Identity {
            conclusion: None,
            writes: Some(Writes { assert, retract }),
            premises,
            reduce: Vec::new(),
            needs: Vec::new(),
            label: Label::default(),
        },
    ))
}

/// Sort `items` by `keys`, the key of each item at its index, moving
/// both alike; equal keys keep their order. A short list, as nearly
/// every rule's writes and premises are, is sorted in place; a longer
/// one is sorted as pairs and taken apart into lists of its length.
fn sort_in_step<T>(keys: &mut Vec<Vec<u8>>, items: &mut Vec<T>) {
    debug_assert_eq!(keys.len(), items.len());
    if keys.len() <= 32 {
        for at in 1..keys.len() {
            let mut to = at;
            while to > 0 && keys[to - 1] > keys[to] {
                keys.swap(to - 1, to);
                items.swap(to - 1, to);
                to -= 1;
            }
        }
        return;
    }
    let mut pairs: Vec<(Vec<u8>, T)> = mem::take(keys).into_iter().zip(mem::take(items)).collect();
    pairs.sort_by(|a, b| a.0.cmp(&b.0));
    keys.reserve_exact(pairs.len());
    items.reserve_exact(pairs.len());
    for (key, item) in pairs {
        keys.push(key);
        items.push(item);
    }
}

/// Drop each item whose key equals the one kept before it, from sorted
/// `keys` and `items` alike, keeping the first.
fn dedup_in_step<T>(keys: &mut Vec<Vec<u8>>, items: &mut Vec<T>) {
    if keys.len() < 2 {
        return;
    }
    let mut kept = 0;
    for at in 1..keys.len() {
        if keys[at] != keys[kept] {
            kept += 1;
            keys.swap(kept, at);
            items.swap(kept, at);
        }
    }
    keys.truncate(kept + 1);
    items.truncate(kept + 1);
}

/// How many places of `premises` hold each of `named`, in its order.
fn uses<'a>(premises: &[Premise], named: &'a BTreeSet<String>) -> Vec<(&'a String, usize)> {
    let mut uses: Vec<(&String, usize)> = named.iter().map(|name| (name, 0)).collect();
    let mut count = |name: &str| {
        if let Ok(at) = uses.binary_search_by_key(&name, |(name, _)| name.as_str()) {
            uses[at].1 += 1;
        }
    };
    for premise in premises {
        let parameters = premise.parameters();
        if parameters.has_shapes() {
            parameters
                .leaves()
                .filter_map(Term::name)
                .for_each(&mut count);
        } else {
            parameters
                .iter()
                .filter_map(|(_, term)| term.name())
                .for_each(&mut count);
        }
    }
    uses
}

/// The variables `premises` use exactly once: in one place of one
/// premise. `named` is every variable the premises name.
fn once_used_by(premises: &[Premise], named: &BTreeSet<String>) -> BTreeSet<String> {
    uses(premises, named)
        .into_iter()
        .filter(|(_, uses)| *uses == 1)
        .map(|(name, _)| name.clone())
        .collect()
}

/// [`ReduceSpec::with`] of `spec` under `names`, in an order of its own: it is
/// a set.
fn renamed_with(spec: &ReduceSpec, names: &Rename) -> Result<Vec<Term<Any>>, TypeError> {
    let renamed = spec.with.iter().map(|term| {
        let term = rename_term(term, names);
        Ok((encode(&term)?, term))
    });
    let mut renamed: Vec<(Vec<u8>, Term<Any>)> = renamed.collect::<Result<_, TypeError>>()?;
    renamed.sort_by(|one, other| one.0.cmp(&other.0));
    Ok(renamed.into_iter().map(|(_, term)| term).collect())
}

/// The variables other than `this` that a rule concluding
/// `conclusion` uses exactly once: in one place of one premise, and
/// nowhere in the head or the reduce clause. `named` is every variable
/// the premises name; the uses are counted beside it, so a rule with
/// none used once builds nothing but the count.
pub(crate) fn once_used(
    conclusion: &ConceptDescriptor,
    premises: &[Premise],
    reduce: &[(String, ReduceSpec)],
    named: &BTreeSet<String>,
) -> BTreeSet<String> {
    let uses = uses(premises, named);
    // The head and the reduce clause read a variable too, so one they
    // name is not used once: a head field's variable layer included.
    let in_head = |name: &str| {
        conclusion.with().iter().any(|(field, descriptor)| {
            field == name
                || (matches!(descriptor.the(), The::Collection { .. })
                    && The::is_key_operand(name, field))
                || head_layer(descriptor) == Some(name)
        })
    };
    // A fold's position is read as its value is.
    let in_reduce = |name: &str| {
        reduce.iter().any(|(_, spec)| {
            let mut read = iter::once(&spec.of).chain(&spec.by).chain(&spec.with);
            read.any(|term| term.name() == Some(name))
        })
    };
    uses.into_iter()
        .filter(|(name, uses)| {
            *uses == 1 && name.as_str() != "this" && !in_head(name) && !in_reduce(name)
        })
        .map(|(name, _)| name.clone())
        .collect()
}

/// The variable a head field writes into as its layer (`in: ?at`), which
/// the body binds: a variable of the rule like any other.
fn head_layer(field: &ConceptFieldDescriptor) -> Option<&str> {
    field.descriptor().layer().and_then(Term::name)
}

/// The variables `premise` holds, each by the slot it fills, in the order
/// of the slots.
pub(crate) fn held(premise: &Premise) -> Vec<(String, String)> {
    let parameters = premise.parameters();
    let named = |(key, term): (&String, &Term<Any>)| Some((key.clone(), term.name()?.to_string()));
    let mut held: Vec<(String, String)> = if parameters.has_shapes() {
        let addressed = parameters.addressed();
        addressed
            .iter()
            .filter_map(|(key, term)| named((key, *term)))
            .collect()
    } else {
        parameters.iter().filter_map(named).collect()
    };
    held.sort();
    held
}

/// `premise` with every variable a hole, encoded: what it is, whatever its
/// variables are called and whichever of them it holds twice. A premise
/// with no wire form is written out instead.
pub(crate) fn shape(premise: &Premise) -> Vec<u8> {
    let holes: Rename = held(premise)
        .into_iter()
        .map(|(_, name)| (name, HOLE.to_string()))
        .collect();
    let renamed = rename_premises(from_ref(premise), &holes).unwrap_or_default();
    let holed = renamed.first().unwrap_or(premise);
    premise_key(holed).unwrap_or_else(|| format!("{holed:?}").into_bytes())
}

/// The premises of a body as atoms, told apart by where the variables they
/// hold occur and never by what those are called.
pub(crate) struct Body {
    atoms: Vec<Atom>,
    /// How many of `atoms` are premises, which come first.
    premises: usize,
    locals: Vec<String>,
    /// Of each of `locals`, where it occurs, as far as refining tells.
    colours: Vec<Colour>,
}

/// Where a variable stands in a [`Body`]: 0 and its place among those
/// refining tells from every other, or that of its branch among the
/// branches, from 1, and its place there.
pub(crate) type Stand = (usize, usize);

impl Body {
    /// The body of `premises`, of these `shapes`. A variable `bound` holds is
    /// one of an atom of its own as well, so that it is told from one nothing
    /// has bound yet.
    pub fn of(
        premises: &[Premise],
        shapes: impl IntoIterator<Item = Vec<u8>>,
        bound: &Environment,
    ) -> Self {
        let mut atoms: Vec<Atom> = premises
            .iter()
            .zip(shapes)
            .map(|(premise, shape)| Atom {
                shape,
                slots: held(premise),
            })
            .collect();
        let locals: BTreeSet<String> = atoms
            .iter()
            .flat_map(|atom| &atom.slots)
            .map(|(_, name)| name.clone())
            .collect();
        let bound = locals.iter().filter(|name| bound.contains(name));
        atoms.extend(bound.map(|name| Atom {
            shape: b"bound".to_vec(),
            slots: vec![(String::new(), name.clone())],
        }));
        let locals: Vec<String> = locals.into_iter().collect();
        let occurrences = Occurrences::new(&locals, &atoms);
        let colours = refine(initial(&occurrences), &occurrences, false);
        Self {
            premises: premises.len(),
            atoms,
            locals,
            colours,
        }
    }

    /// The variables the premise at `index` holds, in the order of its slots.
    pub fn held(&self, index: usize) -> impl Iterator<Item = &String> {
        self.atoms[index].slots.iter().map(|(_, name)| name)
    }

    /// What each premise is among the others, whatever the variables are
    /// called and in whatever order the premises are listed: the colour of its
    /// [`shape`] and of the variables it holds. Two that swap under some
    /// renaming always have one colour. Two of one colour are alike as far as
    /// refining tells, which for bodies as regular as two triangles beside a
    /// hexagon is not all of it.
    pub fn structure(&self) -> Vec<Colour> {
        let locals = self.locals.iter().map(String::as_str);
        let colours: BTreeMap<&str, &Colour> = locals.zip(&self.colours).collect();
        self.atoms[..self.premises]
            .iter()
            .map(|atom| {
                let mut hasher = begin(&[&atom.shape]);
                for (key, name) in &atom.slots {
                    absorb(&mut hasher, key.as_bytes());
                    if let Some(colour) = colours.get(name.as_str()) {
                        absorb(&mut hasher, *colour);
                    }
                }
                *hasher.finalize().as_bytes()
            })
            .collect()
    }

    /// Where each variable stands. Under any other names, or with the
    /// premises listed in another order, each place goes to the same variable
    /// or to one that swaps with it under a renaming that leaves the body what
    /// it is. `None` where [`labelling`] finds more ways to number a branch
    /// than it tries.
    ///
    /// The variables refining tells from every other are fixed, and without
    /// them the rest falls into branches, which share none. So each branch is
    /// numbered by itself, and the branches are sorted by how they are
    /// spelled: two spelled alike swap whole. Numbering the body as one costs
    /// a body of a hundred alike reads seconds.
    pub fn stands(&self) -> Option<BTreeMap<String, Stand>> {
        let mut stands: BTreeMap<String, Stand> = BTreeMap::new();
        let mut fixed: BTreeMap<&str, String> = BTreeMap::new();
        for (at, class) in classes(&self.colours).iter().enumerate() {
            if let [only] = class.as_slice() {
                let name = &self.locals[*only];
                stands.insert(name.clone(), (0, at));
                fixed.insert(name, format!("fixed {at}"));
            }
        }
        let mut branches: Vec<(Vec<u8>, Rename)> = Vec::new();
        for (locals, atoms) in self.branches(&fixed) {
            let named = |classes: &[Vec<String>]| {
                let numbered = classes.iter().enumerate();
                let names = numbered.flat_map(|(at, class)| {
                    let name = format!("{at:08}");
                    class.iter().map(move |local| (local.clone(), name.clone()))
                });
                Ok::<Rename, Infallible>(names.collect())
            };
            let spelled = |names: &Rename| {
                let mut spelled: Vec<_> = atoms
                    .iter()
                    .map(|atom| {
                        let slots = atom.slots.iter();
                        let slots = slots.map(|(key, name)| (key, names.get(name).unwrap_or(name)));
                        (&atom.shape, slots.collect::<Vec<_>>())
                    })
                    .collect();
                spelled.sort();
                Ok(format!("{spelled:?}").into_bytes())
            };
            let Ok(names) = labelling(&locals, &atoms, named, spelled);
            let names = names?;
            let Ok::<_, Infallible>(spelling) = spelled(&names);
            branches.push((spelling, names));
        }
        branches.sort();
        for (at, (_, names)) in branches.into_iter().enumerate() {
            for (local, place) in names {
                stands.insert(local, (at + 1, place.parse().ok()?));
            }
        }
        Some(stands)
    }

    /// The branches the body falls into without the variables of `fixed`: the
    /// variables of each, and the atoms that hold them, in which a fixed one
    /// is called what `fixed` says.
    fn branches(&self, fixed: &BTreeMap<&str, String>) -> Vec<(Vec<String>, Vec<Atom>)> {
        let mut joined = Orbits::new(self.locals.len());
        let places: BTreeMap<&str, usize> = self
            .locals
            .iter()
            .enumerate()
            .filter(|(_, name)| !fixed.contains_key(name.as_str()))
            .map(|(at, name)| (name.as_str(), at))
            .collect();
        let free = |atom: &Atom| -> Vec<usize> {
            let names = atom.slots.iter().map(|(_, name)| name.as_str());
            names.filter_map(|name| places.get(name).copied()).collect()
        };
        for atom in &self.atoms {
            let free = free(atom);
            for pair in free.windows(2) {
                joined.join(&vec![(pair[0], pair[1])]);
            }
        }
        let mut branches: BTreeMap<usize, (Vec<String>, Vec<Atom>)> = BTreeMap::new();
        for (name, at) in &places {
            let branch = branches.entry(joined.find(*at)).or_default();
            branch.0.push(name.to_string());
        }
        for atom in &self.atoms {
            let Some(at) = free(atom).first().copied() else {
                continue;
            };
            let slots = atom.slots.iter().map(|(key, name)| {
                let called = fixed.get(name.as_str()).unwrap_or(name);
                (key.clone(), called.clone())
            });
            let branch = branches.entry(joined.find(at)).or_default();
            branch.1.push(Atom {
                shape: atom.shape.clone(),
                slots: slots.collect(),
            });
        }
        branches.into_values().collect()
    }
}

/// The names a labeling assigns the variables: the spelling with the
/// smallest encoding among those the search visits. A key operand is
/// named after its field, so the labeling's name for it is replaced.
fn label(rule: &Rule<'_>) -> Result<Rename, TypeError> {
    labelling(
        &rule.locals,
        &rule.atoms,
        |classes| names(classes, rule),
        |names| spell(rule, names).map(|(encoded, _)| encoded),
    )?
    .ok_or(TypeError::Unlabellable {
        bound: SEARCH_BOUND,
    })
}

/// The canonical names of `locals`, which occur in `atoms`: colour
/// refinement, then individualisation, as a rule's variables are named.
///
/// `name` gives the names a partition into classes induces, the classes
/// in colour order, and `spell` encodes the whole under a naming. Of the
/// namings the search visits, the one whose encoding is smallest wins;
/// `spell` is asked only once the search branches, so a structure with
/// no tie is never spelled here. With no local, nothing is renamed and
/// neither is asked. An error
/// either gives ends the labelling with that error.
///
/// Two leaves spelled alike name the whole alike, so the permutation
/// that takes one's names to the other's is a symmetry of the whole. The
/// search keeps each it finds, and tries a member of a class only when
/// no symmetry found so far that fixes every variable individualised on
/// the way there takes a member already tried to it: the branch it would
/// open spells, leaf for leaf, as one already visited. The swaps of
/// alike branches, variables that swap together, are checked before the
/// search begins (see [`same_premise`]), so such branches are tried once,
/// whatever order they were written in.
///
/// None when the leaves spell more than [`SEARCH_BOUND`] ways: the
/// spellings a search finds are those of every leaf, whichever it
/// skipped, so every search of the same atoms, whatever their names,
/// finds as many and is refused alike. None too, as a last resort, past
/// [`SEARCH_LIMIT`] leaves however few spellings they hold.
pub fn labelling<E>(
    locals: &[String],
    atoms: &[Atom],
    mut name: impl FnMut(&[Vec<String>]) -> Result<BTreeMap<String, String>, E>,
    mut spell: impl FnMut(&BTreeMap<String, String>) -> Result<Vec<u8>, E>,
) -> Result<Option<BTreeMap<String, String>>, E> {
    if locals.is_empty() {
        return Ok(Some(Rename::new()));
    }
    let occurrences = Occurrences::new(locals, atoms);
    let colours = refine(initial(&occurrences), &occurrences, false);
    let mut walk = Walk {
        locals,
        occurrences: &occurrences,
        name: &mut name,
        spell: &mut spell,
        best: None,
        leaves: 0,
        seen: BTreeMap::new(),
        symmetries: Vec::new(),
        cliques: Vec::new(),
        orbits: Vec::new(),
        path: Vec::new(),
        abort: None,
        refused: false,
    };
    alike(&colours, &mut walk)?;
    search(colours, &mut walk)?;
    if walk.refused {
        return Ok(None);
    }
    Ok(Some(walk.best.map(|(_, names)| names).unwrap_or_default()))
}

/// The most leaves a search visits, however few spellings they hold: a
/// guard against a search that would not end, not a limit a rule meets.
/// The symmetries a search finds keep it to a leaf or two per spelling
/// on every rule it was measured on.
pub const SEARCH_LIMIT: usize = SEARCH_BOUND * 64;

/// What the search carries down: the variables it labels and where they
/// occur, the caller's naming and spelling, the best spelling found so
/// far, how many leaves it has visited, the naming of the first leaf of
/// each spelling, the symmetries found, each a permutation of the
/// places of `locals` given by the places it moves, the alike branches
/// any two of which swap (see [`alike`]), the orbits of each
/// level of the branch it is in once asked (see [`orbit`]), the levels
/// of that branch, the level a symmetry just found closes the branch at,
/// and whether it was refused.
struct Walk<'w, N, S> {
    locals: &'w [String],
    occurrences: &'w Occurrences<'w>,
    name: &'w mut N,
    spell: &'w mut S,
    best: Option<(Vec<u8>, Rename)>,
    leaves: usize,
    seen: BTreeMap<Vec<u8>, Rename>,
    symmetries: Vec<Moved>,
    cliques: Vec<Vec<Vec<usize>>>,
    orbits: Vec<Option<Orbits>>,
    path: Vec<Level>,
    abort: Option<usize>,
    refused: bool,
}

/// A level of the branch the search is in: the place in `locals` of the
/// member it individualised, and of those it tried there before it.
struct Level {
    member: usize,
    tried: Vec<usize>,
}

/// Individualise and refine: at a leaf every variable has its own
/// colour and the spelling it induces is a candidate; elsewhere the
/// first shared colour class is split by trying each member first, but
/// a member a symmetry takes a tried one to (see [`labelling`]).
fn search<E, N, S>(colours: Vec<Colour>, walk: &mut Walk<'_, N, S>) -> Result<(), E>
where
    N: FnMut(&[Vec<String>]) -> Result<Rename, E>,
    S: FnMut(&Rename) -> Result<Vec<u8>, E>,
{
    let classes = classes(&colours);
    let Some(tied) = classes.iter().find(|members| members.len() > 1) else {
        let named: Vec<Vec<String>> = classes
            .iter()
            .map(|members| members.iter().map(|&at| walk.locals[at].clone()).collect())
            .collect();
        return leaf(&named, walk);
    };
    let level = walk.path.len();
    walk.path.push(Level {
        member: 0,
        tried: Vec::with_capacity(tied.len()),
    });
    for &at in tied {
        if orbit(walk, level, at) {
            continue;
        }
        walk.path[level].member = at;
        // The orbits below this level are of the branch under the member
        // it held before.
        walk.orbits.truncate(level + 1);
        let mut split = colours.clone();
        split[at] = hash(&[b"!", &split[at]]);
        let refined = refine(split, walk.occurrences, true);
        search(refined, walk)?;
        if walk.refused || walk.abort.is_some_and(|abort| abort < level) {
            break;
        }
        walk.abort = None;
        walk.path[level].tried.push(at);
    }
    walk.path.pop();
    walk.orbits.truncate(level);
    Ok(())
}

/// A leaf: its spelling is a candidate and, where a leaf before it was
/// spelled alike, the permutation between their namings is a symmetry,
/// which closes the branch at the first level whose member it now takes
/// a tried one to (see [`labelling`]).
fn leaf<E, N, S>(classes: &[Vec<String>], walk: &mut Walk<'_, N, S>) -> Result<(), E>
where
    N: FnMut(&[Vec<String>]) -> Result<Rename, E>,
    S: FnMut(&Rename) -> Result<Vec<u8>, E>,
{
    walk.leaves += 1;
    if walk.leaves > SEARCH_LIMIT {
        walk.refused = true;
        return Ok(());
    }
    let names = (walk.name)(classes)?;
    // A search that never branched has this one leaf, and nothing to
    // compare it with: it wins unspelled, so a rule with no tie is
    // spelled only once its caller spells the labelling it gives.
    if walk.path.is_empty() {
        walk.best = Some((Vec::new(), names));
        return Ok(());
    }
    let encoded = (walk.spell)(&names)?;
    match walk.seen.get(&encoded) {
        Some(earlier) => {
            if let Some(symmetry) = permutation(walk.locals, earlier, &names) {
                found(walk, moved(&symmetry));
                walk.abort = (0..walk.path.len()).find(|&level| {
                    let member = walk.path[level].member;
                    orbit(walk, level, member)
                });
            }
        }
        None if walk.seen.len() >= SEARCH_BOUND => {
            walk.refused = true;
            return Ok(());
        }
        None => {
            walk.seen.insert(encoded.clone(), names.clone());
        }
    }
    if walk.best.as_ref().is_none_or(|(known, _)| encoded < *known) {
        walk.best = Some((encoded, names));
    }
    Ok(())
}

/// A symmetry, by the places it moves: each place it takes elsewhere
/// and the place it takes it to. A swap of two alike branches moves only
/// their variables, so keeping it whole would cost a rule of `n` alike
/// branches `n` places for each of its `n * n / 2` swaps.
type Moved = Vec<(usize, usize)>;

/// The places a permutation moves, each with where it takes it.
fn moved(permutation: &[usize]) -> Moved {
    permutation
        .iter()
        .enumerate()
        .filter(|&(from, &to)| from != to)
        .map(|(from, &to)| (from, to))
        .collect()
}

/// The orbits of the places of `locals` under a set of symmetries: the
/// places each symmetry takes into one another, joined. For permutations
/// these are the orbits of the group they generate, which is what
/// following them from a place reaches.
struct Orbits {
    parent: Vec<usize>,
}

impl Orbits {
    fn new(count: usize) -> Self {
        Self {
            parent: (0..count).collect(),
        }
    }

    fn find(&mut self, mut at: usize) -> usize {
        while self.parent[at] != at {
            self.parent[at] = self.parent[self.parent[at]];
            at = self.parent[at];
        }
        at
    }

    fn join(&mut self, symmetry: &Moved) {
        for &(from, to) in symmetry {
            let (one, other) = (self.find(from), self.find(to));
            if one != other {
                self.parent[one.max(other)] = one.min(other);
            }
        }
    }
}

/// Whether `symmetry` fixes every member individualised above `level`.
fn fixes_above(symmetry: &Moved, path: &[Level], level: usize) -> bool {
    symmetry
        .iter()
        .all(|&(from, _)| path[..level].iter().all(|up| up.member != from))
}

/// Keep a symmetry found, and join it into the orbits of every level
/// already asked whose members above it fixes.
fn found<N, S>(walk: &mut Walk<'_, N, S>, symmetry: Moved) {
    for (level, orbits) in walk.orbits.iter_mut().enumerate() {
        if let Some(orbits) = orbits
            && fixes_above(&symmetry, &walk.path, level)
        {
            orbits.join(&symmetry);
        }
    }
    walk.symmetries.push(symmetry);
}

/// Whether the symmetries found so far that fix every member
/// individualised above `level` take a member tried at `level` to the
/// one at `at`.
///
/// The orbits under them are taken once per level, the first time it is
/// asked, and kept while the members above it stand: a member set at a
/// level drops the orbits below it, and a symmetry found later is joined
/// into those kept (see [`found`]). Taking them anew for each member a
/// level tries, as each member is asked, cost a rule of `n` alike
/// branches about `n` to the fifth.
fn orbit<N, S>(walk: &mut Walk<'_, N, S>, level: usize, at: usize) -> bool {
    if walk.path[level].tried.is_empty() || (walk.symmetries.is_empty() && walk.cliques.is_empty())
    {
        return false;
    }
    if walk.orbits.len() <= level {
        walk.orbits.resize_with(level + 1, || None);
    }
    if walk.orbits[level].is_none() {
        // The members individualised above, marked once, so each
        // symmetry is checked by the few places it moves.
        let mut above = vec![false; walk.locals.len()];
        for up in &walk.path[..level] {
            above[up.member] = true;
        }
        let mut orbits = Orbits::new(walk.locals.len());
        for symmetry in &walk.symmetries {
            #[cfg(test)]
            ORBIT_WORK.with(|work| work.set(work.get() + 1));
            if symmetry.iter().all(|&(from, _)| !above[from]) {
                orbits.join(symmetry);
            }
        }
        // Of a clique, the swap of two branches fixes the members above
        // when neither holds one: the branches holding none are one
        // orbit, place by place, which joining each to the first of them
        // gives without the swap of every pair.
        for clique in &walk.cliques {
            let mut first: Option<&Vec<usize>> = None;
            for branch in clique {
                #[cfg(test)]
                ORBIT_WORK.with(|work| work.set(work.get() + 1));
                if branch.iter().any(|&place| above[place]) {
                    continue;
                }
                match first {
                    None => first = Some(branch),
                    Some(first) => {
                        let swap: Moved =
                            first.iter().copied().zip(branch.iter().copied()).collect();
                        orbits.join(&swap);
                    }
                }
            }
        }
        walk.orbits[level] = Some(orbits);
    }
    let Walk { orbits, path, .. } = &mut *walk;
    let orbits = orbits[level].as_mut().expect("taken above");
    let target = orbits.find(at);
    let reached = path[level]
        .tried
        .iter()
        .any(|&tried| orbits.find(tried) == target);
    #[cfg(test)]
    if CROSS_CHECK.with(Cell::get) {
        assert_eq!(
            reached,
            reached_by_search(walk, level, at),
            "the orbits agree with following the symmetries"
        );
    }
    reached
}

#[cfg(test)]
use std::cell::Cell;

#[cfg(test)]
thread_local! {
    /// The symmetries [`orbit`] has examined, which a test of how the
    /// work grows reads.
    static ORBIT_WORK: Cell<usize> = const { Cell::new(0) };
    /// Whether [`orbit`] checks each answer against
    /// [`reached_by_search`]: on, but for a test of how the work grows,
    /// where that check would cost what the orbits save.
    static CROSS_CHECK: Cell<bool> = const { Cell::new(true) };
}

/// [`orbit`] the way it was first written, by following every symmetry
/// that fixes the members above from the members tried: what the orbits
/// must agree with, checked on every call under test.
#[cfg(test)]
fn reached_by_search<N, S>(walk: &Walk<'_, N, S>, level: usize, at: usize) -> bool {
    let tried = &walk.path[level].tried;
    // Every swap of two branches of a clique, as `alike` once kept them.
    let swaps: Vec<Moved> = walk
        .cliques
        .iter()
        .flat_map(|clique| {
            clique.iter().enumerate().flat_map(move |(at, one)| {
                clique[at + 1..].iter().map(move |other| {
                    let mut swap: Moved = one
                        .iter()
                        .zip(other)
                        .flat_map(|(&a, &b)| [(a, b), (b, a)])
                        .collect();
                    swap.sort_unstable();
                    swap
                })
            })
        })
        .collect();
    let fixing: Vec<&Moved> = walk
        .symmetries
        .iter()
        .chain(&swaps)
        .filter(|symmetry| fixes_above(symmetry, &walk.path, level))
        .collect();
    let mut reached = vec![false; walk.locals.len()];
    let mut pending: Vec<usize> = tried.clone();
    for &from in tried {
        reached[from] = true;
    }
    while let Some(from) = pending.pop() {
        for symmetry in &fixing {
            if let Some(&(_, to)) = symmetry.iter().find(|&&(moved, _)| moved == from)
                && !reached[to]
            {
                reached[to] = true;
                pending.push(to);
            }
        }
    }
    reached[at]
}

/// Symmetries the search would find leaf by leaf, found up front: the
/// swaps of alike branches. Leaving out the variables refinement already
/// tells apart, the rest fall into branches, the variables any atom
/// joins; two branches whose variables take the same colours, each
/// colour once, may swap, the variables of one colour for each other.
/// A permutation of them is a symmetry when the whole spells alike under
/// some naming and under that naming permuted. The swap of the first two
/// and the round of them all, each taken to the next, make every order of
/// them, so two spellings show that any two swap, where one for each
/// branch cost a rule of `n` of them `n` spellings of the whole. They are
/// kept as one clique rather than as each swap: `n` alike branches are
/// `n * n / 2` swaps, and the orbits they make are those of joining each
/// branch to the first (see [`orbit`]).
///
/// Without these, the search finds a swap of two branches only at a leaf
/// below the second, and so descends once per level to find what it
/// skips: a rule of `n` alike branches costs it `n * n / 2` refinements.
/// With them it descends once.
fn alike<E, N, S>(colours: &[Colour], walk: &mut Walk<'_, N, S>) -> Result<(), E>
where
    N: FnMut(&[Vec<String>]) -> Result<Rename, E>,
    S: FnMut(&Rename) -> Result<Vec<u8>, E>,
{
    let classes = classes(colours);
    if classes.iter().all(|members| members.len() == 1) {
        return Ok(());
    }
    let mut alone = vec![false; colours.len()];
    for members in &classes {
        if let [member] = members.as_slice() {
            alone[*member] = true;
        }
    }
    // The branches: variables any atom joins, those told apart left out.
    let mut joined: Vec<usize> = (0..colours.len()).collect();
    fn root(joined: &mut [usize], mut at: usize) -> usize {
        while joined[at] != at {
            joined[at] = joined[joined[at]];
            at = joined[at];
        }
        at
    }
    for places in &walk.occurrences.places {
        let mut first: Option<usize> = None;
        for &place in places.iter().flatten() {
            if alone[place] {
                continue;
            }
            match first {
                None => first = Some(place),
                Some(first) => {
                    let (one, other) = (root(&mut joined, first), root(&mut joined, place));
                    joined[one.max(other)] = one.min(other);
                }
            }
        }
    }
    let mut branches: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
    for (place, alone) in alone.iter().enumerate() {
        if !alone {
            let at = root(&mut joined, place);
            branches.entry(at).or_default().push(place);
        }
    }
    // The atoms of each branch: an atom joins the variables it holds that are
    // not told apart, so it is of one branch at most.
    let mut held: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
    for (index, places) in walk.occurrences.places.iter().enumerate() {
        let tied = places.iter().flatten().find(|&&place| !alone[place]);
        if let Some(&place) = tied {
            let at = root(&mut joined, place);
            held.entry(at).or_default().push(index);
        }
    }
    // Branches alike: the same colours, each once, in the same atoms.
    let mut groups: BTreeMap<_, Vec<Branch<'_>>> = BTreeMap::new();
    for (at, members) in branches {
        let count = members.len();
        let branch: Branch<'_> = members.iter().map(|&at| (&colours[at], at)).collect();
        if branch.len() < count {
            continue;
        }
        let signature: Vec<&Colour> = branch.keys().copied().collect();
        let atoms = held.get(&at).map(Vec::as_slice).unwrap_or_default();
        let within = within(walk.occurrences, atoms, colours, &alone);
        groups.entry((signature, within)).or_default().push(branch);
    }
    groups.retain(|_, alike| alike.len() > 1);
    if groups.is_empty() {
        return Ok(());
    }
    let in_order = |order: &[usize]| -> Vec<Vec<String>> {
        order
            .iter()
            .map(|&at| vec![walk.locals[at].clone()])
            .collect()
    };
    let given: Vec<usize> = (0..colours.len()).collect();
    let given = (walk.name)(&in_order(&given))?;
    let spelled = (walk.spell)(&given)?;
    // Named in the given order permuted: each variable takes the name the one
    // it is taken to had.
    let mut symmetric = |permuted: &[usize]| -> Result<bool, E> {
        let renamed = (walk.name)(&in_order(permuted))?;
        Ok((walk.spell)(&renamed)? == spelled)
    };
    for alike in groups.into_values() {
        // The swap of the first two and the round of them all make every
        // order of the branches, so where both are symmetries any two swap.
        let all = symmetric(&round(colours.len(), &alike[..2]))?
            && (alike.len() == 2 || symmetric(&round(colours.len(), &alike))?);
        let clique = if all {
            alike
        } else {
            // The atoms do not say what tells some of them apart, so each is
            // asked for.
            let mut others = alike.into_iter();
            let mut swapping: Vec<Branch<'_>> = others.next().into_iter().collect();
            for other in others {
                let pair = [swapping[0].clone(), other];
                if symmetric(&round(colours.len(), &pair))? {
                    let [_, other] = pair;
                    swapping.push(other);
                }
            }
            swapping
        };
        // Each branch is its places in colour order.
        if clique.len() > 1 {
            walk.cliques.push(
                clique
                    .into_iter()
                    .map(|branch| branch.into_values().collect())
                    .collect(),
            );
        }
    }
    Ok(())
}

/// A branch of a rule: the places of its variables, by their colours.
type Branch<'a> = BTreeMap<&'a Colour, usize>;

/// What a slot of an atom of a branch holds: a variable of the branch, which
/// its colour alone tells from the others of it, or what no branch shares.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Beside<'a> {
    Branch(&'a Colour),
    Alone(usize),
    Fixed(&'a str),
}

/// An atom of a branch: its shape, and what each of its slots holds.
type AtomWithin<'a> = (&'a [u8], Vec<(&'a str, Beside<'a>)>);

/// The atoms at `indexes`, those of one branch, whatever its variables are
/// called and in whatever order they stand. Two branches that swap have the
/// same.
fn within<'a>(
    occurrences: &'a Occurrences<'a>,
    indexes: &[usize],
    colours: &'a [Colour],
    alone: &[bool],
) -> Vec<AtomWithin<'a>> {
    let mut atoms: Vec<_> = indexes
        .iter()
        .map(|&index| {
            let atom = &occurrences.atoms[index];
            let places = &occurrences.places[index];
            let mut slots: Vec<(&str, Beside<'_>)> = atom
                .slots
                .iter()
                .zip(places)
                .map(|((key, name), place)| {
                    let beside = match place {
                        Some(place) if alone[*place] => Beside::Alone(*place),
                        Some(place) => Beside::Branch(&colours[*place]),
                        None => Beside::Fixed(name),
                    };
                    (key.as_str(), beside)
                })
                .collect();
            slots.sort();
            (atom.shape.as_slice(), slots)
        })
        .collect();
    atoms.sort();
    atoms
}

/// The permutation of `count` places that takes each of `branches` to the next
/// and the last to the first, colour by colour, and fixes every other place. Of
/// two branches it is their swap.
fn round(count: usize, branches: &[Branch<'_>]) -> Vec<usize> {
    let mut permuted: Vec<usize> = (0..count).collect();
    let next = branches.iter().cycle().skip(1);
    for (branch, next) in branches.iter().zip(next) {
        for (&at, &to) in branch.values().zip(next.values()) {
            permuted[at] = to;
        }
    }
    permuted
}

/// The permutation of the places of `locals` that takes each variable to
/// the one `earlier` gives the name `names` gives it: a symmetry, when
/// both spell the whole alike. None unless both name every local, no two
/// alike.
fn permutation(locals: &[String], earlier: &Rename, names: &Rename) -> Option<Vec<usize>> {
    let named: BTreeMap<&String, usize> = locals
        .iter()
        .enumerate()
        .map(|(at, local)| Some((earlier.get(local)?, at)))
        .collect::<Option<_>>()?;
    let permutation: Vec<usize> = locals
        .iter()
        .map(|local| named.get(names.get(local)?).copied())
        .collect::<Option<_>>()?;
    let mut image = permutation.clone();
    image.sort_unstable();
    image.dedup();
    (named.len() == locals.len() && image.len() == locals.len()).then_some(permutation)
}

/// A variable's colour: a hash of where it occurs and, round by round,
/// of the colours beside it.
type Colour = [u8; 32];

/// Where each variable occurs: for each of `locals`, by place, the atoms
/// it occurs in and the slot it fills there, in the atoms' order; for
/// each slot of each atom, the place of the variable it holds, if a
/// local; whether each atom's slots are in key order; and, made only
/// once a search branches, the hash of each occurrence's shape and key
/// begun, which every refinement after goes on from.
struct Occurrences<'a> {
    atoms: &'a [Atom],
    of: Vec<Vec<(usize, usize)>>,
    places: Vec<Vec<Option<usize>>>,
    sorted: Vec<bool>,
    begun: OnceCell<Vec<Vec<blake3::Hasher>>>,
}

impl<'a> Occurrences<'a> {
    fn new(locals: &'a [String], atoms: &'a [Atom]) -> Self {
        let at: BTreeMap<&str, usize> = locals
            .iter()
            .enumerate()
            .map(|(at, local)| (local.as_str(), at))
            .collect();
        let places: Vec<Vec<Option<usize>>> = atoms
            .iter()
            .map(|atom| {
                atom.slots
                    .iter()
                    .map(|(_, name)| at.get(name.as_str()).copied())
                    .collect()
            })
            .collect();
        // Counted first, so each list is made at its size once.
        let mut sizes = vec![0usize; locals.len()];
        for place in places.iter().flatten().flatten() {
            sizes[*place] += 1;
        }
        let mut of: Vec<Vec<(usize, usize)>> = sizes.into_iter().map(Vec::with_capacity).collect();
        for (index, held) in places.iter().enumerate() {
            for (slot, place) in held.iter().enumerate() {
                if let Some(place) = place {
                    of[*place].push((index, slot));
                }
            }
        }
        let sorted = atoms
            .iter()
            .map(|atom| atom.slots.is_sorted_by(|a, b| a.0 <= b.0))
            .collect();
        Self {
            atoms,
            of,
            places,
            sorted,
            begun: OnceCell::new(),
        }
    }

    /// The hash of the shape and key of the `nth` occurrence of the
    /// variable at `place` begun: kept once `kept` asks for it, a search
    /// refining the same occurrences again and again, and made afresh
    /// otherwise, a rule refined once keeping nothing.
    fn begin(&self, place: usize, nth: usize, kept: bool) -> blake3::Hasher {
        if kept {
            let begun = self.begun.get_or_init(|| {
                self.of
                    .iter()
                    .map(|of| {
                        of.iter()
                            .map(|&(index, slot)| self.start(index, slot))
                            .collect()
                    })
                    .collect()
            });
            return begun[place][nth].clone();
        }
        let (index, slot) = self.of[place][nth];
        self.start(index, slot)
    }

    fn start(&self, index: usize, slot: usize) -> blake3::Hasher {
        let atom = &self.atoms[index];
        begin(&[&atom.shape, atom.slots[slot].0.as_bytes()])
    }
}

/// Each variable's starting colour, by place: the shapes and keys it
/// occurs under.
fn initial(occurrences: &Occurrences<'_>) -> Vec<Colour> {
    occurrences
        .of
        .iter()
        .map(|of| {
            let mut occurring: Vec<Colour> = of
                .iter()
                .map(|&(index, slot)| *occurrences.start(index, slot).finalize().as_bytes())
                .collect();
            occurring.sort_unstable();
            hash_all(&occurring)
        })
        .collect()
}

/// Refine colours by the colours of the variables each occurrence
/// sits beside, until the partition stops splitting. A colour only
/// ever folds its own history in, so classes never merge. A name an
/// atom holds that is not among the variables is fixed, not labelled,
/// and its colour is its own name. A search, refining again after each
/// split, `kept`s the hashes every round begins with.
fn refine(mut colours: Vec<Colour>, occurrences: &Occurrences<'_>, kept: bool) -> Vec<Colour> {
    let mut distinct = count(&colours);
    let mut around: Vec<Option<Vec<Colour>>> = vec![None; occurrences.atoms.len()];
    let most = occurrences.of.iter().map(Vec::len).max().unwrap_or(0);
    let mut occurring: Vec<Colour> = Vec::with_capacity(most);
    loop {
        // Each atom's neighbours are the same for every variable in it,
        // so they are made once a round.
        around.iter_mut().for_each(|neighbours| *neighbours = None);
        let next: Vec<Colour> = occurrences
            .of
            .iter()
            .zip(&colours)
            .enumerate()
            .map(|(place, (of, own))| {
                occurring.clear();
                for (nth, (index, _)) in of.iter().enumerate() {
                    let neighbours = around[*index]
                        .get_or_insert_with(|| neighbours(occurrences, *index, &colours));
                    let mut hasher = occurrences.begin(place, nth, kept);
                    for colour in neighbours.iter() {
                        absorb(&mut hasher, colour);
                    }
                    occurring.push(*hasher.finalize().as_bytes());
                }
                occurring.sort_unstable();
                let mut hasher = begin(&[own]);
                for colour in &occurring {
                    absorb(&mut hasher, colour);
                }
                *hasher.finalize().as_bytes()
            })
            .collect();
        let refined = count(&next);
        colours = next;
        if refined == distinct {
            return colours;
        }
        distinct = refined;
    }
}

/// The colour of each slot of the atom at `index`, beside its key, in
/// the order of the slots' keys. Slots under one key say nothing apart,
/// so among them the colours are in their own order, not their names':
/// with every key once, as a rule's atoms have, this is the slots'
/// order, and a rule's labelling is as it was.
fn neighbours(occurrences: &Occurrences<'_>, index: usize, colours: &[Colour]) -> Vec<Colour> {
    let atom = &occurrences.atoms[index];
    let places = &occurrences.places[index];
    let colour = |slot: usize| {
        let (key, other) = &atom.slots[slot];
        let colour = match places[slot] {
            Some(place) => colours[place].as_slice(),
            None => other.as_bytes(),
        };
        hash(&[key.as_bytes(), colour])
    };
    // Slots are in key order, so the slots of one key stand together:
    // each key's run is put in its colours' order. With every key once
    // nothing moves.
    if occurrences.sorted[index] {
        let mut neighbours: Vec<Colour> = (0..atom.slots.len()).map(colour).collect();
        let mut start = 0;
        for run in atom.slots.chunk_by(|a, b| a.0 == b.0) {
            let end = start + run.len();
            if run.len() > 1 {
                neighbours[start..end].sort_unstable();
            }
            start = end;
        }
        return neighbours;
    }
    // Atoms given out of key order are put in it first.
    let mut neighbours: Vec<(&str, Colour)> = (0..atom.slots.len())
        .map(|slot| (atom.slots[slot].0.as_str(), colour(slot)))
        .collect();
    neighbours.sort_by(|a, b| a.0.cmp(b.0).then_with(|| a.1.cmp(&b.1)));
    neighbours.into_iter().map(|(_, colour)| colour).collect()
}

fn count(colours: &[Colour]) -> usize {
    let mut distinct: Vec<&Colour> = colours.iter().collect();
    distinct.sort_unstable();
    distinct.dedup();
    distinct.len()
}

/// The colour classes in colour order, each listing its members by
/// place, in the order of the places.
fn classes(colours: &[Colour]) -> Vec<Vec<usize>> {
    let mut by_colour: BTreeMap<&Colour, Vec<usize>> = BTreeMap::new();
    for (at, colour) in colours.iter().enumerate() {
        by_colour.entry(colour).or_default().push(at);
    }
    by_colour.into_values().collect()
}

/// Canonical names in class order: `~0`, `~1`, ... Every variable but
/// `this` is renamed, so nothing is left for them to collide with. A
/// key operand takes its field's name with the key suffix, since the
/// head's encoding derives it from the field.
fn names(classes: &[Vec<String>], rule: &Rule<'_>) -> Result<Rename, TypeError> {
    let mut names: Rename = classes
        .iter()
        .flatten()
        .enumerate()
        .map(|(index, local)| (local.clone(), format!("{PREFIX}{index}")))
        .collect();
    for (field, key) in &rule.fields {
        if let Some(key) = key {
            let canonical = The::key_operand(canonical_name(&names, field)?);
            names.insert(key.clone(), canonical);
        }
    }
    Ok(names)
}

/// The canonical name of `name`, which every variable of a rule but
/// `this` has.
fn canonical_name<'a>(names: &'a Rename, name: &str) -> Result<&'a String, TypeError> {
    names.get(name).ok_or_else(|| TypeError::TypeInference {
        reason: format!("?{name} has no canonical name"),
    })
}

/// The rule under `names`: head re-keyed, premises renamed and sorted
/// by encoding, reduce re-keyed and renamed, and the whole encoded
/// for comparison.
fn spell(rule: &Rule<'_>, names: &Rename) -> Result<(Vec<u8>, Identity), TypeError> {
    let fields: Vec<(String, ConceptFieldDescriptor)> = rule
        .conclusion
        .with()
        .iter()
        .map(|(name, field)| {
            let field = match head_layer(field) {
                Some(layer) => field.in_layer(rename_term(&Term::var(layer), names)),
                None => field.clone(),
            };
            Ok((canonical_name(names, name)?.clone(), field))
        })
        .collect::<Result<_, TypeError>>()?;
    let conclusion = ConceptDescriptor::try_from(fields)?;
    let mut renamed = rename_premises(rule.premises, names)?;
    orient(&mut renamed, true)?;
    // Sized up front: collected through a `Result` the vector would grow
    // one push at a time, and every rule identity is spelled here.
    let mut keyed: Vec<(Vec<u8>, Premise)> = Vec::with_capacity(renamed.len());
    for (at, premise) in renamed.into_iter().enumerate() {
        // Fields and slots only their variables told apart are told
        // apart now that the variables are named.
        let premise = match rule.classes.get(at).and_then(Option::as_ref) {
            Some(classes) => rekey_premise(&premise, &Term::clone, classes)?.0,
            None => premise,
        };
        let key = encode_premise(&premise).ok_or_else(|| TypeError::TypeInference {
            reason: "a premise that encoded stopped encoding under other names".to_string(),
        })?;
        keyed.push((key, premise));
    }
    keyed.sort_by(|a, b| a.0.cmp(&b.0));
    let mut reduce: Vec<(String, ReduceSpec)> = rule
        .reduce
        .iter()
        .map(|(field, spec)| {
            Ok((
                canonical_name(names, field)?.clone(),
                ReduceSpec {
                    apply: spec.apply,
                    of: rename_term(&spec.of, names),
                    listed: spec.listed.clone(),
                    by: spec.by.as_ref().map(|by| rename_term(by, names)),
                    with: renamed_with(spec, names)?,
                    fits: spec.fits.clone(),
                },
            ))
        })
        .collect::<Result<_, TypeError>>()?;
    reduce.sort_by(|a, b| a.0.cmp(&b.0));
    let mut encoded = encode(&conclusion)?;
    let reduced = encode(&reduce)?;
    encoded.reserve(
        keyed
            .iter()
            .map(|(key, _)| size_of::<u64>() + key.len())
            .sum::<usize>()
            + reduced.len(),
    );
    for (key, _) in &keyed {
        encoded.extend_from_slice(&(key.len() as u64).to_be_bytes());
        encoded.extend_from_slice(key);
    }
    encoded.extend(reduced);
    Ok((
        encoded,
        Identity {
            writes: None,
            conclusion: Some(conclusion),
            premises: keyed.into_iter().map(|(_, premise)| premise).collect(),
            reduce,
            needs: Vec::new(),
            label: Label::default(),
        },
    ))
}

/// `premise` with each concept it applies re-keyed by what its fields and
/// layer slots are (see [`rekey`]), read with its variables held out, so
/// two spellings that name a premise's fields or slots differently read
/// as one. Beside it, the class of each name it gives: the names no
/// structure without variables tells apart share one.
///
/// A concept whose fields all encode apart and none of which reads in a
/// variable layer has nothing a name could order: its fields are named in
/// the order of their encodings and nothing else is read, as every rule's
/// were before layer slots, at no cost beyond it.
fn unnamed(premise: &Premise, holes: &Rename) -> Result<(Premise, Rename), TypeError> {
    let query = match premise {
        Premise::Assert(Proposition::Concept(query))
        | Premise::Unless(Negation(Proposition::Concept(query))) => query,
        other => return Ok((other.clone(), Rename::new())),
    };
    let mut fields: Vec<(Vec<u8>, &str, &ConceptFieldDescriptor)> = query
        .predicate
        .with()
        .iter()
        .map(|(name, field)| Ok((encode(field)?, name, field)))
        .collect::<Result<_, TypeError>>()?;
    fields.sort_by(|a, b| (&a.0, a.1).cmp(&(&b.0, b.1)));
    let plain = fields.windows(2).all(|pair| pair[0].0 != pair[1].0)
        && fields
            .iter()
            .all(|(_, _, field)| field.descriptor().layer().and_then(Term::name).is_none());
    if !plain {
        return rekey_premise(premise, &|term| rename_term(term, holes), &Rename::new());
    }
    let mut renamed: Vec<(String, ConceptFieldDescriptor)> = Vec::with_capacity(fields.len());
    let mut moved: Rename = Rename::new();
    for (index, (_, name, field)) in fields.iter().enumerate() {
        let key = format!("#{index}");
        moved.insert(name.to_string(), key.clone());
        moved.insert(The::key_operand(name), The::key_operand(&key));
        renamed.push((key, (*field).clone()));
    }
    let query = ConceptQuery {
        predicate: ConceptDescriptor::try_from(renamed)?,
        terms: query
            .terms
            .rekeyed(|key| moved.get(key).cloned().unwrap_or_else(|| key.to_string())),
    };
    let premise = match premise {
        Premise::Unless(_) => Premise::Unless(Negation(Proposition::Concept(query))),
        _ => Premise::Assert(Proposition::Concept(query)),
    };
    Ok((premise, Rename::new()))
}

/// Whether two premises are one premise: written alike, or alike but for
/// the names they give their concept's fields and layer slots and the
/// descriptions they carry, none of which is part of what they match.
/// Two attribute premises are one when written alike, which their
/// queries are but for the handle each mints for its claim.
///
/// Two premises that bind other terms, or apply concepts of other
/// attributes, are told apart without building anything, so only a
/// premise that may be written twice is read as the identity reads it.
fn same_premise(one: &Premise, other: &Premise) -> Result<bool, TypeError> {
    if one == other {
        return Ok(true);
    }
    let (first, second) = match (one, other) {
        (
            Premise::Assert(Proposition::Concept(first)),
            Premise::Assert(Proposition::Concept(second)),
        )
        | (
            Premise::Unless(Negation(Proposition::Concept(first))),
            Premise::Unless(Negation(Proposition::Concept(second))),
        ) => (first, second),
        // An attribute premise written twice: the two differ only in
        // the handle each query stores its claim under.
        (
            Premise::Assert(Proposition::Attribute(first)),
            Premise::Assert(Proposition::Attribute(second)),
        )
        | (
            Premise::Unless(Negation(Proposition::Attribute(first))),
            Premise::Unless(Negation(Proposition::Attribute(second))),
        ) => return Ok(first.reads_as(second)),
        _ => return Ok(false),
    };
    let (fields, others) = (first.predicate.with(), second.predicate.with());
    if fields.iter().len() != others.iter().len()
        || !fields
            .iter()
            .all(|(_, field)| others.iter().any(|(_, other)| field.the() == other.the()))
    {
        return Ok(false);
    }
    let (terms, others) = (&first.terms, &second.terms);
    if !terms.has_shapes()
        && !others.has_shapes()
        && (terms.iter().count() != others.iter().count()
            || !terms
                .iter()
                .all(|(_, term)| others.iter().any(|(_, other)| term == other)))
    {
        return Ok(false);
    }
    let plain = Rename::new();
    Ok(unnamed(&unsaid(one)?, &plain)?.0 == unnamed(&unsaid(other)?, &plain)?.0)
}

/// A digest two premises [`same_premise`] finds one always share: the
/// premise's kind and the terms it binds, in any order. A premise one is
/// with another binds the same terms under other keys at most, so two of
/// different digests are never compared. A premise whose terms sit in
/// shapes is digested by its kind alone.
fn digest(premise: &Premise) -> u64 {
    let parameters = premise.parameters();
    let shapes = parameters.has_shapes();
    let (mut terms, mut count) = (0u64, 0usize);
    if !shapes {
        for (_, term) in parameters.iter() {
            let mut hasher = DefaultHasher::new();
            term.hash(&mut hasher);
            terms = terms.wrapping_add(hasher.finish());
            count += 1;
        }
    }
    let mut hasher = DefaultHasher::new();
    mem::discriminant(premise).hash(&mut hasher);
    (shapes, count, terms).hash(&mut hasher);
    hasher.finish()
}

/// How many premises a rule has before the search for one written twice
/// digests them first. Below it every pair is compared, which costs less
/// than digesting each premise does: [`same_premise`] tells apart two
/// premises over other attributes or terms without building anything.
/// From it on, the pairs outnumber the premises enough that digesting
/// costs less. Set by `measure_the_search_for_repeated_premises`, in a
/// release build: with 2 or 3 premises comparing every pair took 38 to
/// 330 ns and digesting 230 to 330 ns; with 4 premises over one
/// attribute digesting already took 575 ns to comparing's 875 ns, and
/// from 6 premises on digesting costs less whatever they read.
const DIGESTED: usize = 4;

/// Whether a premise is written more than once (see [`same_premise`]).
/// In a rule of [`DIGESTED`] premises or more, only premises of one
/// [`digest`] are compared, so a rule whose premises all bind different
/// terms, as most do, compares none.
fn repeats(premises: &[Premise]) -> Result<bool, TypeError> {
    if premises.len() < DIGESTED {
        pairwise_repeats(premises)
    } else {
        digested_repeats(premises)
    }
}

/// [`repeats`], comparing every pair.
fn pairwise_repeats(premises: &[Premise]) -> Result<bool, TypeError> {
    for (at, premise) in premises.iter().enumerate() {
        for earlier in &premises[..at] {
            if same_premise(earlier, premise)? {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// [`repeats`], comparing only premises of one [`digest`].
fn digested_repeats(premises: &[Premise]) -> Result<bool, TypeError> {
    let digests: Vec<u64> = premises.iter().map(digest).collect();
    let mut sorted = digests.clone();
    sorted.sort_unstable();
    if sorted.windows(2).all(|pair| pair[0] != pair[1]) {
        return Ok(false);
    }
    for (at, premise) in premises.iter().enumerate() {
        for (earlier, known) in premises[..at].iter().zip(&digests) {
            if *known == digests[at] && same_premise(earlier, premise)? {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// `premises` with each concept premise narrowed to the fields it binds
/// ([`ConceptQuery::narrowed`]): an optional field bound to a blank, or
/// left out, is dropped. A required field read in a layer and bound to a
/// blank is left out too: it reads what the field left out reads, and
/// the identity reads the two alike, so the body writes them alike.
fn narrowed(premises: Vec<Premise>) -> Vec<Premise> {
    fn settled(query: ConceptQuery) -> ConceptQuery {
        let mut query = query.narrowed();
        let blanks: Vec<String> = query
            .predicate
            .with()
            .iter()
            .filter(|(name, field)| blank_layered(&query, name, field))
            .map(|(name, _)| name.to_string())
            .collect();
        for name in blanks {
            query.terms.remove(&name);
        }
        query
    }
    premises
        .into_iter()
        .map(|premise| match premise {
            Premise::Assert(Proposition::Concept(query)) => {
                Premise::Assert(Proposition::Concept(settled(query)))
            }
            Premise::Unless(Negation(Proposition::Concept(query))) => {
                Premise::Unless(Negation(Proposition::Concept(settled(query))))
            }
            other => other,
        })
        .collect()
}

/// Whether `query` binds its required field `name`, read in a layer, to
/// a blank. One typed by a listing is none: it says which values the
/// field is read of, which no field left out says.
fn blank_layered(query: &ConceptQuery, name: &str, field: &ConceptFieldDescriptor) -> bool {
    !field.is_optional()
        && field.descriptor().layer().is_some()
        && query.terms.get(name).is_some_and(Term::says_nothing)
}

/// The variables `premises` read a relation in the layer of: such a read finds
/// the facts stored in each layer, one row a layer, where a blank in its place
/// finds what rules deduce beside them and elects one value across every layer
/// (R45, `:in ?layer` against `:in _`), so the variable is not spelled as a
/// blank though used once.
///
/// A concept premise needs no arm here: a layered field it leaves unbound
/// is given a variable of its own (see [`unjoined`]).
fn layers_read(premises: &[Premise]) -> HashSet<&str> {
    let layers = premises.iter().filter_map(|premise| {
        let (Premise::Assert(proposition) | Premise::Unless(Negation(proposition))) = premise;
        let layer = match proposition {
            Proposition::Attribute(query) => query.layer(),
            Proposition::OptionalAttribute(query) => query.query().layer(),
            Proposition::Shaped(shaped) => match &**shaped {
                Shaped::Read(read) => &read.layer,
                _ => return None,
            },
            _ => return None,
        };
        layer.name()
    });
    layers.collect()
}

/// Whether `premise` is a concept premise binding a required field read
/// in a layer to a blank (see [`narrowed`]).
fn blank_in_layer(premise: &Premise) -> bool {
    match premise {
        Premise::Assert(Proposition::Concept(query))
        | Premise::Unless(Negation(Proposition::Concept(query))) => query
            .predicate
            .with()
            .iter()
            .any(|(name, field)| blank_layered(query, name, field)),
        _ => false,
    }
}

/// `premises` with each written once (see [`same_premise`]), at its first
/// place. In a rule of [`DIGESTED`] premises or more, only premises of one
/// [`digest`] are compared.
pub(crate) fn distinct(premises: Vec<Premise>) -> Result<Vec<Premise>, TypeError> {
    if premises.len() < DIGESTED {
        let mut once: Vec<Premise> = Vec::with_capacity(premises.len());
        'premises: for premise in premises {
            for known in &once {
                if same_premise(known, &premise)? {
                    continue 'premises;
                }
            }
            once.push(premise);
        }
        return Ok(once);
    }
    let mut once: Vec<(u64, Premise)> = Vec::with_capacity(premises.len());
    'premises: for premise in premises {
        let digest = digest(&premise);
        for (known, earlier) in &once {
            if *known == digest && same_premise(earlier, &premise)? {
                continue 'premises;
            }
        }
        once.push((digest, premise));
    }
    Ok(once.into_iter().map(|(_, premise)| premise).collect())
}

/// `premises` with the layer slots of each concept premise read as what
/// they are: a slot per layer the premise binds, and a slot per layer it
/// leaves unbound. None when no premise has a slot to read otherwise,
/// which most rules do not, and nothing is built.
///
/// A field reading in `?at`, where `at` is a field of the premise, a
/// collection field's key or `this`, reads in a slot the premise leaves unbound,
/// whatever it binds `at` to: what the premise binds under `at` is the
/// field's value, and a rule runs the slot as one nothing binds, so the
/// field read in it reads in any layer, as the release before ran it
/// too. Only a variable written as the layer's binding and the field's
/// value both joins the two (`in: ?s` with `s: ?w` and `at: ?w`). Such a
/// slot reads in what a slot of its own left unbound reads in. Two slots
/// bound to one term read in one layer, as one slot does. Each such pair
/// of spellings is one rule, and once every slot is one of its own and
/// every bound layer one slot, no field's name and no slot's says
/// anything, so none can order anything.
///
/// A concept a field's value conforms to is read as a premise that binds
/// nothing, so its layers are read the same way, at any depth.
fn unjoined(premises: &[Premise]) -> Result<Option<Vec<Premise>>, TypeError> {
    fn query(premise: &Premise) -> Option<&ConceptQuery> {
        match premise {
            Premise::Assert(Proposition::Concept(query))
            | Premise::Unless(Negation(Proposition::Concept(query))) => Some(query),
            _ => None,
        }
    }
    /// Whether `name` is a parameter of the premise's concept: its
    /// entity `this`, a field or a collection field's key.
    fn parameter(query: &ConceptQuery, name: &str) -> bool {
        name == "this"
            || query.predicate.with().iter().any(|(field, descriptor)| {
                field == name
                    || (matches!(descriptor.the(), The::Collection { .. })
                        && The::is_key_operand(name, field))
            })
    }
    /// What the premise binds `name` to, unless nothing or a blank.
    fn bound(query: &ConceptQuery, name: &str) -> Option<Pattern> {
        query
            .terms
            .pattern(name)
            .filter(|pattern| !matches!(pattern, Pattern::Term(term) if term.is_blank()))
    }
    /// Whether a slot of `query` reads otherwise than as one of its own:
    /// one named like a field, one bound to a blank, which binds it to
    /// nothing, or two bound to one term.
    fn joins(query: &ConceptQuery) -> bool {
        let mut slots: Vec<&str> = Vec::new();
        for (_, field) in query.predicate.with().iter() {
            let Some(slot) = field.descriptor().layer().and_then(Term::name) else {
                continue;
            };
            if parameter(query, slot)
                || (query.terms.contains(slot) && bound(query, slot).is_none())
                || bound(query, slot)
                    .as_ref()
                    .and_then(constant_layer)
                    .is_some()
            {
                return true;
            }
            if !slots.contains(&slot) {
                slots.push(slot);
            }
        }
        let bindings: Vec<Pattern> = slots.iter().filter_map(|slot| bound(query, slot)).collect();
        bindings
            .iter()
            .enumerate()
            .any(|(at, one)| bindings[at + 1..].contains(one))
    }
    /// Whether a concept a field of `concept` conforms to, or one below it,
    /// has a slot that [`joins`].
    fn conforms_joined(concept: &ConceptDescriptor) -> bool {
        concept
            .with()
            .iter()
            .filter_map(|(_, field)| field.conforms())
            .any(|target| joins(&read_alone(target)) || conforms_joined(target))
    }
    if !premises
        .iter()
        .filter_map(query)
        .any(|query| joins(query) || conforms_joined(&query.predicate))
    {
        return Ok(None);
    }
    // Names no author's parameter has, each tried until free.
    let mut fresh = 0usize;
    let mut next = |used: &dyn Fn(&str) -> bool| loop {
        let name = format!("\u{0}{fresh}");
        fresh += 1;
        if !used(&name) {
            return name;
        }
    };
    let mut unjoined = Vec::with_capacity(premises.len());
    for premise in premises {
        let Some(query) =
            query(premise).filter(|query| joins(query) || conforms_joined(&query.predicate))
        else {
            unjoined.push(premise.clone());
            continue;
        };
        let conformed;
        let query = match conforms_joined(&query.predicate) {
            false => query,
            true => {
                conformed = ConceptQuery {
                    predicate: conforming_unjoined(&query.predicate)?,
                    terms: query.terms.clone(),
                };
                &conformed
            }
        };
        let free = |name: &str| query.terms.contains(name) || parameter(query, name);
        let mut terms = query.terms.clone();
        // Each bound layer's slot, and each unbound slot's own.
        let mut layers: Vec<(Pattern, String)> = Vec::new();
        let mut unbound: BTreeMap<&str, String> = BTreeMap::new();
        let mut fields: Vec<(String, ConceptFieldDescriptor)> = Vec::new();
        for (name, field) in query.predicate.with().iter() {
            let Some(slot) = field.descriptor().layer().and_then(Term::name) else {
                fields.push((name.to_string(), field.clone()));
                continue;
            };
            // A field's name binds the field: its slot is left unbound.
            let layer = if parameter(query, slot) {
                None
            } else {
                terms.remove(slot);
                bound(query, slot)
            };
            // A slot bound to a layer's entity reads in that layer, as
            // the field naming the layer itself does.
            if let Some(constant) = layer.as_ref().and_then(constant_layer) {
                fields.push((name.to_string(), field.in_layer(constant)));
                continue;
            }
            let renamed = match layer {
                Some(pattern) => match layers.iter().find(|(known, _)| *known == pattern) {
                    Some((_, renamed)) => renamed.clone(),
                    None => {
                        let renamed = next(&free);
                        layers.push((pattern, renamed.clone()));
                        renamed
                    }
                },
                None => match unbound.get(slot) {
                    Some(renamed) => renamed.clone(),
                    None => {
                        let renamed = next(&free);
                        unbound.insert(slot, renamed.clone());
                        renamed
                    }
                },
            };
            fields.push((name.to_string(), field.in_layer(Term::var(&renamed))));
        }
        for (pattern, slot) in layers {
            terms.set(slot, pattern);
        }
        let query = ConceptQuery {
            predicate: ConceptDescriptor::try_from(fields)?,
            terms,
        };
        unjoined.push(match premise {
            Premise::Unless(_) => Premise::Unless(Negation(Proposition::Concept(query))),
            _ => Premise::Assert(Proposition::Concept(query)),
        });
    }
    Ok(Some(unjoined))
}

/// `concept` as it is read where a field's value conforms to it: by its
/// entity alone, so as a premise that binds nothing.
fn read_alone(concept: &ConceptDescriptor) -> ConceptQuery {
    ConceptQuery {
        predicate: concept.clone(),
        terms: Parameters::new(),
    }
}

/// `concept` with each concept a field of it conforms to read as
/// [`unjoined`] reads a premise.
fn conforming_unjoined(concept: &ConceptDescriptor) -> Result<ConceptDescriptor, TypeError> {
    let fields = concept
        .with()
        .iter()
        .map(|(name, field)| {
            let Some(target) = field.conforms() else {
                return Ok((name.to_string(), field.clone()));
            };
            let read = Premise::Assert(Proposition::Concept(read_alone(target)));
            let target = match unjoined(&[read])?.as_deref() {
                Some([Premise::Assert(Proposition::Concept(query))]) => query.predicate.clone(),
                _ => target.clone(),
            };
            Ok((name.to_string(), field.conforming_as(target)))
        })
        .collect::<Result<Vec<_>, TypeError>>()?;
    ConceptDescriptor::try_from(fields)
}

/// The layer a slot bound to `pattern` reads in, when the pattern is a
/// layer's entity: the term a field naming that layer itself holds.
fn constant_layer(pattern: &Pattern) -> Option<Term<Entity>> {
    match pattern {
        Pattern::Term(term) => match term.as_constant() {
            Some(value @ Value::Entity(_)) => Some(Term::Constant(value.clone())),
            _ => None,
        },
        _ => None,
    }
}

/// [`rekey`] over the concept `premise` applies, if it applies one.
fn rekey_premise(
    premise: &Premise,
    read: &impl Fn(&Term<Any>) -> Term<Any>,
    prior: &Rename,
) -> Result<(Premise, Rename), TypeError> {
    Ok(match premise {
        Premise::Assert(Proposition::Concept(query)) => {
            let (query, classes) = rekey(query, read, prior)?;
            (Premise::Assert(Proposition::Concept(query)), classes)
        }
        Premise::Unless(Negation(Proposition::Concept(query))) => {
            let (query, classes) = rekey(query, read, prior)?;
            (
                Premise::Unless(Negation(Proposition::Concept(query))),
                classes,
            )
        }
        other => (other.clone(), Rename::new()),
    })
}

/// A field of a concept premise, as [`rekey`] orders it: its class under
/// an earlier re-keying, its descriptor's encoding with its variable
/// layer held out, what the premise binds to it and to its key, the field
/// whose parameter its layer is, when it is one (see [`Layer::Joined`]),
/// and the fields whose layer is its own parameter.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
struct FieldKey {
    rank: usize,
    shape: Vec<u8>,
    binding: Vec<u8>,
    key: Vec<u8>,
    joined: Vec<u8>,
    joining: Vec<Vec<u8>>,
}

/// The layer a field of a concept premise reads in, as [`rekey`] keys it.
///
/// The parameters a concept application binds, its fields, a collection
/// field's key and its layer slots, share one name space: a layer slot
/// named like a field is that field's parameter, and it is re-keyed as
/// that field's parameter, never as a slot of its own, so a field and a
/// slot never share a key.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Layer<'q> {
    /// A constant layer, or none.
    Fixed,
    /// A slot of its own, named as the author named it.
    Slot(&'q str),
    /// The parameter of the field at this place in the given order, its
    /// key's when `keyed`.
    Joined { at: usize, keyed: bool },
}

/// A layer slot of a concept premise, as [`rekey`] orders it: its class
/// under an earlier re-keying, what the premise binds it to (nothing
/// when it binds it to nothing or to a blank, which reads in any layer
/// as much as no binding does), and the keys of the fields that read in
/// it, sorted.
type SlotKey = (usize, Option<Vec<u8>>, Vec<FieldKey>);

/// `query` with its fields named `#0`, `#1`, … and its variable layers
/// (`in: ?at`, slots of the concept the author names as they name a
/// field) `#n`, `#n+1`, … after the `n` fields, each in an order set by
/// what it is rather than what it is called, and the terms bound to
/// them carried over. A slot bound to a blank is left unbound.
///
/// What a field or a slot is reads its bindings through `read`, which
/// holds the rule's variables out before they are labelled, and leaves
/// them in once they are. The slots are ordered first, each by what binds
/// it and by the fields reading in it; then the fields, each by what it
/// reads and binds, and then by the place of its slot, so the fields of
/// one slot stand together. Fields and slots that tie are interchangeable
/// as far as `read` can tell, and each takes one class, which `prior`
/// gives back to a later re-keying to order them first by.
fn rekey(
    query: &ConceptQuery,
    read: &impl Fn(&Term<Any>) -> Term<Any>,
    prior: &Rename,
) -> Result<(ConceptQuery, Rename), TypeError> {
    let rank = |key: &str| {
        prior
            .get(key)
            .and_then(|class| class.strip_prefix('#')?.parse::<usize>().ok())
            .unwrap_or(0)
    };
    let binding = |name: &str| -> Result<Vec<u8>, TypeError> {
        match query.terms.shape(name) {
            Some(shape) => {
                let reference = reference::pattern(&shape.map_terms(read)).ok_or_else(|| {
                    TypeError::TypeInference {
                        reason: format!("a pattern with no reference under {name}"),
                    }
                })?;
                let mut bytes = vec![2];
                bytes.extend(reference.as_bytes());
                Ok(bytes)
            }
            None => match query.terms.get(name) {
                Some(term) => {
                    let mut bytes = vec![1];
                    bytes.extend(encode(&read(term))?);
                    Ok(bytes)
                }
                None => Ok(vec![0]),
            },
        }
    };
    let given: Vec<(&str, &ConceptFieldDescriptor)> = query.predicate.with().iter().collect();
    // Which field's parameter a name is, the field's own or its key's.
    let parameter = |name: &str| {
        given
            .iter()
            .position(|(field, _)| *field == name)
            .map(|at| (at, false))
            .or_else(|| {
                given
                    .iter()
                    .position(|(field, descriptor)| {
                        matches!(descriptor.the(), The::Collection { .. })
                            && The::is_key_operand(name, field)
                    })
                    .map(|at| (at, true))
            })
    };
    let bound = |name: &str| query.terms.get(name).is_some_and(|term| !term.is_blank());
    let mut layers: Vec<Layer<'_>> = Vec::with_capacity(given.len());
    let mut keys: Vec<FieldKey> = Vec::with_capacity(given.len());
    for (name, field) in &given {
        let layer = match field.descriptor().layer().and_then(Term::name) {
            None => Layer::Fixed,
            Some(slot) => match parameter(slot) {
                Some((at, keyed)) => Layer::Joined { at, keyed },
                _ => Layer::Slot(slot),
            },
        };
        let shape = match layer {
            Layer::Fixed => encode(field)?,
            _ => encode(&field.in_layer(Term::var(HOLE)))?,
        };
        layers.push(layer);
        keys.push(FieldKey {
            rank: rank(name),
            shape,
            binding: binding(name)?,
            key: binding(&The::key_operand(name))?,
            ..FieldKey::default()
        });
    }
    // A field whose layer is another's parameter reads in that field's
    // value, so each is told apart by the other.
    let plain: Vec<FieldKey> = keys.clone();
    for (at, layer) in layers.iter().enumerate() {
        if let Layer::Joined { at: target, keyed } = *layer {
            let FieldKey {
                shape,
                binding,
                key,
                ..
            } = &plain[target];
            let joined = &mut keys[at].joined;
            joined.push(u8::from(keyed));
            for part in [shape, binding, key] {
                joined.extend((part.len() as u64).to_be_bytes());
                joined.extend(part);
            }
            let mut reader = plain[at].shape.clone();
            reader.extend(&plain[at].binding);
            keys[target].joining.push(reader);
        }
    }
    for key in &mut keys {
        key.joining.sort();
    }

    let mut slots: BTreeMap<&str, SlotKey> = BTreeMap::new();
    for (at, layer) in layers.iter().enumerate() {
        let Layer::Slot(slot) = *layer else {
            continue;
        };
        if !slots.contains_key(slot) {
            let binding = if bound(slot) {
                Some(binding(slot)?)
            } else {
                None
            };
            slots.insert(slot, (rank(slot), binding, Vec::new()));
        }
        if let Some((_, _, members)) = slots.get_mut(slot) {
            members.push(keys[at].clone());
        }
    }
    let mut slots: Vec<(SlotKey, &str)> = slots
        .into_iter()
        .map(|(slot, mut key)| {
            key.2.sort();
            (key, slot)
        })
        .collect();
    slots.sort_by(|a, b| a.0.cmp(&b.0));
    let place = |layer: Layer<'_>| match layer {
        Layer::Slot(slot) => slots.iter().position(|s| s.1 == slot),
        _ => None,
    };
    // The fields in order: by what each is, then by the place of its
    // slot, so the fields of one slot stand together; and a field reading
    // in another's parameter by where that field stands, so fields alike
    // pair with the fields alike they read in the same way however named.
    let mut order: Vec<usize> = (0..given.len()).collect();
    order.sort_by(|a, b| {
        keys[*a]
            .cmp(&keys[*b])
            .then_with(|| place(layers[*a]).cmp(&place(layers[*b])))
    });
    let mut standing = vec![0usize; given.len()];
    for (at, field) in order.iter().enumerate() {
        standing[*field] = at;
    }
    let target = |layer: Layer<'_>| match layer {
        Layer::Joined { at, .. } => Some(standing[at]),
        _ => None,
    };
    order.sort_by(|a, b| {
        keys[*a]
            .cmp(&keys[*b])
            .then_with(|| place(layers[*a]).cmp(&place(layers[*b])))
            .then_with(|| target(layers[*a]).cmp(&target(layers[*b])))
    });
    for (at, field) in order.iter().enumerate() {
        standing[*field] = at;
    }

    // Fields and slots each have names of their own: a slot named like a
    // field is renamed as a slot, apart from the field.
    let mut fields_moved = Rename::new();
    let mut slots_moved = Rename::new();
    let mut classes = Rename::new();
    let count = given.len();
    let mut class = 0;
    for (at, field) in order.iter().enumerate() {
        let alike = at > 0 && {
            let before = order[at - 1];
            let read = |layer: Layer<'_>| place(layer).map(|place| &slots[place].0);
            keys[before] == keys[*field] && read(layers[before]) == read(layers[*field])
        };
        if !alike {
            class = at;
        }
        let (name, _) = given[*field];
        let renamed = format!("#{at}");
        fields_moved.insert(name.to_string(), renamed.clone());
        fields_moved.insert(The::key_operand(name), The::key_operand(&renamed));
        classes.insert(renamed.clone(), format!("#{class}"));
        classes.insert(
            The::key_operand(&renamed),
            The::key_operand(&format!("#{class}")),
        );
    }
    let mut class = 0;
    for (at, (key, slot)) in slots.iter().enumerate() {
        if at == 0 || slots[at - 1].0 != *key {
            class = at;
        }
        let renamed = format!("#{}", count + at);
        slots_moved.insert(slot.to_string(), renamed.clone());
        classes.insert(renamed, format!("#{}", count + class));
    }
    let renamed: Vec<(String, ConceptFieldDescriptor)> = order
        .iter()
        .enumerate()
        .map(|(at, field)| {
            let (_, descriptor) = given[*field];
            let descriptor = match layers[*field] {
                Layer::Fixed => descriptor.clone(),
                Layer::Slot(slot) => descriptor.in_layer(Term::var(&slots_moved[slot])),
                Layer::Joined { at: target, keyed } => {
                    let renamed = format!("#{}", standing[target]);
                    let parameter = if keyed {
                        The::key_operand(&renamed)
                    } else {
                        renamed
                    };
                    descriptor.in_layer(Term::var(parameter))
                }
            };
            (format!("#{at}"), descriptor)
        })
        .collect();
    // A slot bound to a blank is left unbound. A field's parameter is
    // renamed as the field, never as a slot.
    let mut terms = query.terms.clone();
    for (key, slot) in &slots {
        if key.1.is_none() && terms.contains(slot) {
            terms.remove(slot);
        }
    }
    let terms = terms.rekeyed(|key| {
        fields_moved
            .get(key)
            .or_else(|| slots_moved.get(key))
            .cloned()
            .unwrap_or_else(|| key.to_string())
    });
    Ok((
        ConceptQuery {
            predicate: ConceptDescriptor::try_from(renamed)?,
            terms,
        },
        classes,
    ))
}

/// Fields and layer slots nothing but their variables tells apart occur
/// under one key, their class, so which of them was named first decides
/// no colour.
fn class_slots(slots: &mut [(String, String)], classes: &Rename) {
    for (key, _) in slots.iter_mut() {
        let (name, rest) = match key.split_once('.') {
            Some((name, rest)) => (name, Some(rest)),
            None => (key.as_str(), None),
        };
        if let Some(class) = classes.get(name) {
            *key = match rest {
                Some(rest) => format!("{class}.{rest}"),
                None => class.clone(),
            };
        }
    }
    slots.sort();
}

/// The classes of `classes` when two names share one, which is when a
/// labelled spelling has to re-key its premise again to tell them apart.
fn tied(classes: Rename) -> Option<Rename> {
    let distinct: BTreeSet<&String> = classes.values().collect();
    (distinct.len() < classes.len()).then_some(classes)
}

/// A premise with what is no part of any identity dropped from its
/// concepts: descriptions, and the names of the concepts their fields
/// conform to (see [`unsaid_concept`]).
fn unsaid(premise: &Premise) -> Result<Premise, TypeError> {
    let strip = |query: &ConceptQuery| -> Result<ConceptQuery, TypeError> {
        Ok(ConceptQuery {
            predicate: unsaid_concept(&query.predicate)?,
            terms: query.terms.clone(),
        })
    };
    Ok(match premise {
        Premise::Assert(Proposition::Concept(query)) => {
            Premise::Assert(Proposition::Concept(strip(query)?))
        }
        Premise::Unless(Negation(Proposition::Concept(query))) => {
            Premise::Unless(Negation(Proposition::Concept(strip(query)?)))
        }
        other => other.clone(),
    })
}

/// `concept` without descriptions, each concept a field of it conforms to
/// spelled by what it reads.
///
/// Such a concept is read by its entity alone, so nothing outside it names
/// its fields or the slots of its variable layers, and what it calls them
/// says nothing. Left in, the names would reach the labelling, which reads
/// a premise's encoding, and number the variables of one rule two ways.
fn unsaid_concept(concept: &ConceptDescriptor) -> Result<ConceptDescriptor, TypeError> {
    fn spelled(concept: &ConceptDescriptor) -> Result<ConceptDescriptor, TypeError> {
        if concept
            .with()
            .iter()
            .all(|(_, field)| field.conforms().is_none())
        {
            return Ok(concept.clone());
        }
        let fields = concept
            .with()
            .iter()
            .map(|(name, field)| {
                let field = match field.conforms() {
                    None => field.clone(),
                    Some(target) => {
                        let (read, _) =
                            rekey(&read_alone(&spelled(target)?), &Term::clone, &Rename::new())?;
                        field.conforming_as(read.predicate)
                    }
                };
                Ok((name.to_string(), field))
            })
            .collect::<Result<Vec<_>, TypeError>>()?;
        ConceptDescriptor::try_from(fields)
    }
    spelled(&concept.without_descriptions())
}

/// A premise's encoding: its polarity, then its proposition. `None`
/// for a premise the formal notation cannot express.
///
/// A premise that holds a map or a list of terms has no wire
/// form to encode. It has a reference (see
/// [`reference`](crate::rule::reference)), which is a function of the
/// premise and of nothing else, and that orders it and tells it apart
/// here. Its polarity is tagged apart from an encoded premise's, so the
/// two never read as one another.
fn encode_premise(premise: &Premise) -> Option<Vec<u8>> {
    let (tag, proposition) = match premise {
        Premise::Assert(proposition) => (0u8, proposition),
        Premise::Unless(negation) => (1u8, &negation.0),
    };
    if pattern::holds_shape(proposition) {
        let mut bytes = vec![tag + 2];
        bytes.extend(reference::proposition(proposition)?.as_bytes());
        return Some(bytes);
    }
    // The buffer has room from the start, and does not grow to its size
    // step by step.
    let mut bytes = Vec::with_capacity(ENCODED);
    bytes.push(tag);
    serde_ipld_dagcbor::to_writer(&mut bytes, proposition).ok()?;
    Some(bytes)
}

/// How many bytes an encoded premise is given room for at first. More would
/// allocate what most premises never fill, and less grows the buffer more
/// often.
const ENCODED: usize = 128;

fn encode<T: serde::Serialize>(value: &T) -> Result<Vec<u8>, TypeError> {
    serde_ipld_dagcbor::to_vec(value).map_err(|error| TypeError::TypeInference {
        reason: format!("encoding a rule for its identity: {error}"),
    })
}

/// The labeled variables among `parameters`, by key, in key order.
fn slots<'a>(
    parameters: impl Iterator<Item = (&'a String, &'a Term<Any>)>,
    locals: &[String],
) -> Vec<(String, String)> {
    let mut slots: Vec<(String, String)> = parameters
        .filter_map(|(key, term)| {
            let name = term.name()?;
            locals
                .iter()
                .any(|local| local == name)
                .then(|| (key.clone(), name.to_string()))
        })
        .collect();
    slots.sort();
    slots
}

fn hash(parts: &[&[u8]]) -> Colour {
    *begin(parts).finalize().as_bytes()
}

/// A hash of `parts` begun, each part after its length, to go on with
/// more parts.
fn begin(parts: &[&[u8]]) -> blake3::Hasher {
    let mut hasher = blake3::Hasher::new();
    for part in parts {
        absorb(&mut hasher, part);
    }
    hasher
}

/// `part`, after its length, into `hasher`.
fn absorb(hasher: &mut blake3::Hasher, part: &[u8]) {
    hasher.update(&(part.len() as u64).to_be_bytes());
    hasher.update(part);
}

fn hash_all(parts: &[Colour]) -> Colour {
    let mut hasher = blake3::Hasher::new();
    for part in parts {
        absorb(&mut hasher, part);
    }
    *hasher.finalize().as_bytes()
}

#[cfg(test)]
mod constant_tests;

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use serde_json::{Value, json};
    use std::cell::Cell;
    use std::collections::BTreeMap;
    #[cfg(not(target_arch = "wasm32"))]
    use std::time::{Duration, Instant};

    use crate::error::TypeError;

    use crate::concept::query::ConceptRules;
    use crate::rule::deductive::DeductiveRule;
    use crate::rule::deductive::descriptor::DeductiveRuleDescriptor;

    /// A concept of one entity-valued field.
    fn head(field: &str, attribute: &str) -> Value {
        json!({ "with": { field: { "the": attribute, "as": "entity:" } } })
    }

    /// `of knows is`, each a variable name.
    fn knows(of: &str, is: &str) -> Value {
        json!({
            "assert": head("knows", "social/knows"),
            "where": {
                "this": { "?": { "name": of } },
                "knows": { "?": { "name": is } }
            }
        })
    }

    fn rule_headed(field: &str, when: Vec<Value>) -> DeductiveRule {
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
            "deduce": head(field, "social/friend"),
            "when": when,
        }))
        .expect("descriptor parses");
        descriptor.compile().expect("rule compiles")
    }

    fn rule(when: Vec<Value>) -> DeductiveRule {
        rule_headed("friend", when)
    }

    /// `of knows _`, the value a blank.
    fn knows_someone(of: &str) -> Value {
        json!({
            "assert": head("knows", "social/knows"),
            "where": {
                "this": { "?": { "name": of } },
                "knows": { "?": {} }
            }
        })
    }

    /// A rule concluding `friend` of who `this` knows, from a premise
    /// reading `knows` and `seen` as `with` and `bound` spell them.
    fn knows_and_seen(with: Value, bound: Value) -> DeductiveRule {
        let mut fields = json!({
            "knows": { "the": "social/knows", "as": "entity:" }
        });
        let mut terms = json!({
            "this": { "?": { "name": "this" } },
            "knows": { "?": { "name": "friend" } }
        });
        for (name, field) in with.as_object().expect("fields") {
            fields[name] = field.clone();
        }
        for (name, term) in bound.as_object().expect("terms") {
            terms[name] = term.clone();
        }
        rule(vec![
            json!({ "assert": { "with": fields }, "where": terms }),
        ])
    }

    /// One rule, one identity and one body: a field read in a named layer,
    /// or in a slot the premise binds to that layer, is read in that
    /// layer; and a layered field bound to a blank reads what it reads
    /// left unbound.
    #[dialog_common::test]
    fn it_stores_one_body_for_a_layer_named_in_a_field_or_in_its_slot() {
        let seen = |layer: Value| json!({ "seen": { "the": "social/seen", "as": "entity:", "in": layer } });
        let named = knows_and_seen(seen(json!("session:")), json!({}));
        let slot = knows_and_seen(
            seen(json!({ "?": { "name": "c" } })),
            json!({ "c": "session:" }),
        );
        assert_eq!(named.this(), slot.this(), "one identity");
        assert_eq!(named.encode(), slot.encode(), "one body");

        let blank = knows_and_seen(
            seen(json!({ "?": { "name": "s" } })),
            json!({ "seen": { "?": {} } }),
        );
        let unbound = knows_and_seen(seen(json!({ "?": { "name": "s" } })), json!({}));
        assert_eq!(blank.this(), unbound.this(), "one identity");
        assert_eq!(blank.encode(), unbound.encode(), "one body");
    }

    /// An attribute read in a layer variable it alone names finds the facts
    /// stored in each layer (R45): the variable is kept, so the rule is not
    /// the one whose layer is a blank, which finds what rules deduce too,
    /// and elects across every layer.
    #[dialog_common::test]
    fn it_keeps_the_layer_a_read_alone_names() {
        for cardinality in ["one", "many"] {
            let read = |layer: Value| {
                json!({
                    "assert": { "the": { "symbol:": "social/seen" }, "cardinality": cardinality },
                    "where": { "of": { "?": { "name": "friend" } }, "is": { "?": {} }, "in": layer }
                })
            };
            let each = read(json!({ "?": { "name": "layer" } }));
            let blank = read(json!({ "?": {} }));
            let each = rule(vec![knows("this", "friend"), each]);
            let every = rule(vec![knows("this", "friend"), blank]);
            assert_ne!(each.this(), every.this(), "{cardinality}: each layer's");
            let stored = DeductiveRule::decode(&every.encode()).expect("decodes");
            assert_eq!(stored.this(), every.this(), "{cardinality}: its identity");
        }
    }

    /// A read whose layer is a blank and one with no layer are one read
    /// across every layer: one identity and one body, which spells no `in`.
    #[dialog_common::test]
    fn it_spells_a_blank_layer_as_none() {
        for cardinality in ["one", "many"] {
            let read = |layer: Option<Value>| {
                let mut read = json!({
                    "assert": { "the": { "symbol:": "social/seen" }, "cardinality": cardinality },
                    "where": { "of": { "?": { "name": "friend" } }, "is": { "?": {} } }
                });
                if let Some(layer) = layer {
                    read["where"]["in"] = layer;
                }
                rule(vec![knows("this", "friend"), read])
            };
            let none = read(None);
            let blank = read(Some(json!({ "?": {} })));
            assert_eq!(none.this(), blank.this(), "{cardinality}: one identity");
            assert_eq!(none.encode(), blank.encode(), "{cardinality}: one body");
        }
    }

    /// An attribute premise written twice, under `when` or under
    /// `unless`, is the premise once: one identity and one body, as for a
    /// concept premise written twice.
    #[dialog_common::test]
    fn it_stores_one_body_for_an_attribute_premise_written_twice() {
        let read = |of: &str, is: Value| {
            json!({
                "assert": { "the": { "symbol:": "social/seen" }, "cardinality": "many" },
                "where": { "of": { "?": { "name": of } }, "is": is }
            })
        };
        let seen = read("friend", json!({ "?": { "name": "this" } }));
        let once = rule(vec![knows("this", "friend"), seen.clone()]);
        let twice = rule(vec![knows("this", "friend"), seen.clone(), seen]);
        assert_eq!(once.this(), twice.this(), "one identity");
        assert_eq!(once.encode(), twice.encode(), "one body");

        let blank = read("friend", json!({ "?": {} }));
        let once = rule(vec![knows("this", "friend"), blank.clone()]);
        let twice = rule(vec![knows("this", "friend"), blank.clone(), blank]);
        assert_eq!(once.this(), twice.this(), "one identity, a blank read");
        assert_eq!(once.encode(), twice.encode(), "one body, a blank read");

        let absent = read("friend", json!({ "?": { "name": "this" } }));
        let descriptor = |unless: Vec<Value>| -> DeductiveRule {
            let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
                "deduce": head("friend", "social/friend"),
                "when": [knows("this", "friend")],
                "unless": unless,
            }))
            .expect("descriptor");
            descriptor.compile().expect("compiles")
        };
        let once = descriptor(vec![absent.clone()]);
        let twice = descriptor(vec![absent.clone(), absent]);
        assert_eq!(once.this(), twice.this(), "one identity, under unless");
        assert_eq!(once.encode(), twice.encode(), "one body, under unless");
    }

    /// An absence test written twice, its optional field bound to a
    /// variable each copy uses once, is the test once: it compiles, as
    /// the single copy does, to one identity and one body. Counted
    /// twice, the variable would read as a join, and the field it binds
    /// under `unless` as one nothing binds.
    #[dialog_common::test]
    fn it_compiles_an_absence_test_written_twice_beside_an_optional_field() {
        let absent = json!({
            "assert": { "with": {
                "knows": { "the": "social/knows", "as": "entity:" },
                "seen": { "the": "social/seen", "as": "entity:", "optional": true }
            } },
            "where": { "this": { "?": { "name": "friend" } }, "seen": { "?": { "name": "w" } } }
        });
        let compile = |unless: Vec<Value>| {
            serde_json::from_value::<DeductiveRuleDescriptor>(json!({
                "deduce": head("friend", "social/friend"),
                "when": [knows("this", "friend")],
                "unless": unless,
            }))
            .expect("descriptor parses")
            .compile()
        };
        let once = compile(vec![absent.clone()]).expect("the test once compiles");
        let twice = compile(vec![absent.clone(), absent]).expect("the test twice compiles");
        assert_eq!(once.this(), twice.this(), "one identity");
        assert_eq!(once.encode(), twice.encode(), "one body");
    }

    /// A body variable used once matches what a blank matches, and binds
    /// nothing anything else reads: naming it does not make another rule,
    /// and the body stored for one decodes to the other's identity.
    #[dialog_common::test]
    fn it_identifies_a_once_used_variable_with_a_blank() {
        let named = rule(vec![knows("this", "friend"), knows("this", "z")]);
        let blank = rule(vec![knows("this", "friend"), knows_someone("this")]);
        assert_eq!(named.this(), blank.this());
        assert_eq!(named.canonical_descriptor(), blank.canonical_descriptor());
        let decoded = DeductiveRule::decode(&named.encode()).expect("the body decodes");
        assert_eq!(decoded.this(), blank.this());
    }

    /// A variable used twice is a join, not a blank: `this` knowing
    /// someone who knows someone is not `this` knowing two people.
    #[dialog_common::test]
    fn it_keeps_a_variable_used_twice_apart_from_blanks() {
        let joined = rule(vec![
            knows("this", "friend"),
            knows("friend", "z"),
            knows("z", "w"),
        ]);
        let apart = rule(vec![
            knows("this", "friend"),
            knows_someone("friend"),
            json!({
                "assert": head("knows", "social/knows"),
                "where": { "this": { "?": {} }, "knows": { "?": { "name": "w" } } }
            }),
        ]);
        assert_ne!(joined.this(), apart.this());
    }

    /// Under `unless` only a blank is a once-used variable: a named
    /// variable the absence test alone uses has nothing to bind it, so
    /// the rule is refused, and the blank spelling is the one rule
    /// there is. A once-used variable beside an absence test is a blank
    /// as anywhere else.
    #[dialog_common::test]
    fn it_identifies_a_once_used_variable_with_a_blank_beside_unless() {
        let absent = |is: Value| {
            json!({
                "assert": head("knows", "social/knows"),
                "where": { "this": { "?": { "name": "friend" } }, "knows": is }
            })
        };
        let compile = |when: Vec<Value>, unless: Value| {
            serde_json::from_value::<DeductiveRuleDescriptor>(json!({
                "deduce": head("friend", "social/friend"),
                "when": when,
                "unless": [unless],
            }))
            .expect("descriptor parses")
            .compile()
        };
        let named_inside = compile(
            vec![knows("this", "friend")],
            absent(json!({ "?": { "name": "z" } })),
        );
        assert!(
            matches!(&named_inside, Err(TypeError::RequiredBindings { .. })),
            "{:?}",
            named_inside.map(|rule| rule.this())
        );
        let blank_inside = compile(vec![knows("this", "friend")], absent(json!({ "?": {} })));
        assert!(blank_inside.is_ok(), "{blank_inside:?}");

        let named = compile(
            vec![knows("this", "friend"), knows("this", "z")],
            absent(json!({ "?": {} })),
        )
        .expect("rule compiles");
        let blank = compile(
            vec![knows("this", "friend"), knows_someone("this")],
            absent(json!({ "?": {} })),
        )
        .expect("rule compiles");
        assert_eq!(named.this(), blank.this());
    }

    /// A head field no premise binds is used once, in the head, and is
    /// no blank: the rule is refused when it compiles, as it was.
    #[dialog_common::test]
    fn it_refuses_a_head_field_the_body_does_not_bind() {
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
            "deduce": head("friend", "social/friend"),
            "when": [knows("this", "x"), knows("x", "y"), knows("y", "x")],
        }))
        .expect("descriptor parses");
        let compiled = descriptor.compile();
        assert!(
            matches!(
                &compiled,
                Err(TypeError::UnboundVariable { variable, .. }) if variable == "friend"
            ),
            "{:?}",
            compiled.map(|rule| rule.this())
        );
    }

    /// A head field named `this`, the entity's own name, is refused
    /// with a typed error where it panicked looking up its canonical
    /// name, which only the entity does not get.
    #[dialog_common::test]
    fn it_refuses_a_head_field_named_this() {
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
            "deduce": head("this", "social/friend"),
            "when": [knows("this", "x")],
        }))
        .expect("descriptor parses");
        let compiled = descriptor.compile();
        assert!(
            matches!(
                &compiled,
                Err(TypeError::ReservedField { field }) if field == "this"
            ),
            "{compiled:?}"
        );
    }

    /// A field a premise's concept, or a concept one conforms to, names as
    /// it names its entity or a collection field's key is refused: the rule
    /// joined the two, and its stored body did not, so it answered
    /// otherwise once read back.
    #[dialog_common::test]
    fn it_refuses_a_premise_field_named_as_another_parameter() {
        let entries = json!({ "the": { "domain": "doc.part", "keyed": "dictionary" },
            "as": "entity:" });
        let title = json!({ "the": "doc/title", "as": "text:" });
        let var = |name: &str| json!({ "?": { "name": name } });
        let compile = |with: serde_json::Value, conformed: bool| {
            let (with, field) = match conformed {
                false => (with, "parts"),
                true => (
                    json!({ "parts": { "the": "doc/owner", "as": "entity:",
                        "conforms": { "with": with } } }),
                    "parts",
                ),
            };
            let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
                "deduce": head("friend", "social/friend"),
                "when": [{ "assert": { "with": with },
                    "where": { "this": var("this"), field: var("friend") } }],
            }))
            .expect("descriptor parses");
            descriptor.compile()
        };
        for conformed in [false, true] {
            for named in ["this", "parts/key"] {
                let refused = compile(json!({ "parts": entries, named: title }), conformed);
                assert!(
                    matches!(&refused, Err(TypeError::ReservedField { field }) if field == named),
                    "{named}, conformed {conformed}: {refused:?}"
                );
            }
            // The key of no collection field beside it is a name like any other.
            for named in ["title", "other/key"] {
                compile(json!({ "parts": entries, named: title }), conformed)
                    .unwrap_or_else(|error| panic!("{named}, conformed {conformed}: {error}"));
            }
        }
    }

    /// Calling a local `x` or `a` does not make another rule.
    #[dialog_common::test]
    fn it_identifies_a_rule_by_its_body_not_its_variable_names() {
        let x = rule(vec![knows("this", "x"), knows("x", "friend")]);
        let a = rule(vec![knows("this", "a"), knows("a", "friend")]);
        assert_eq!(x.this(), a.this());
        assert_eq!(x.canonical_descriptor(), a.canonical_descriptor());
    }

    /// Nor does calling the head's field `friend` or `buddy`: the
    /// field name only ties a body variable to the attribute.
    #[dialog_common::test]
    fn it_identifies_a_rule_regardless_of_its_head_field_names() {
        let friend = rule_headed("friend", vec![knows("this", "x"), knows("x", "friend")]);
        let buddy = rule_headed("buddy", vec![knows("this", "x"), knows("x", "buddy")]);
        assert_eq!(friend.this(), buddy.this());
        assert_eq!(
            friend.conclusion().with().keys().collect::<Vec<_>>(),
            vec!["friend"],
            "the working spelling keeps the given field name"
        );
        assert_eq!(
            buddy.conclusion().with().keys().collect::<Vec<_>>(),
            vec!["buddy"]
        );
    }

    /// Listing the premises in another order does not either.
    #[dialog_common::test]
    fn it_identifies_a_rule_regardless_of_premise_order() {
        let forward = rule(vec![knows("this", "x"), knows("x", "friend")]);
        let backward = rule(vec![knows("x", "friend"), knows("this", "x")]);
        assert_eq!(forward.this(), backward.this());
    }

    /// Two bodies with the same premises connected differently are two
    /// rules: a branch at the first hop is not a branch at the second.
    #[dialog_common::test]
    fn it_tells_apart_bodies_that_connect_their_locals_differently() {
        let early = rule(vec![
            knows("this", "x"),
            knows("x", "y"),
            knows("y", "friend"),
            knows("x", "z"),
        ]);
        let late = rule(vec![
            knows("this", "x"),
            knows("x", "y"),
            knows("y", "friend"),
            knows("y", "z"),
        ]);
        assert_ne!(early.this(), late.this());
    }

    /// Locals refinement cannot tell apart (two parallel paths) are
    /// still named the same way whichever is written first.
    #[dialog_common::test]
    fn it_breaks_symmetric_ties_the_same_way_for_every_spelling() {
        let xy = rule(vec![
            knows("this", "x"),
            knows("this", "y"),
            knows("x", "friend"),
            knows("y", "friend"),
        ]);
        let ba = rule(vec![
            knows("b", "friend"),
            knows("this", "b"),
            knows("a", "friend"),
            knows("this", "a"),
        ]);
        assert_eq!(xy.this(), ba.this());
    }

    /// A two-field head deriving `social/<x>` and `social/<y>` from
    /// `source/<x>` and `source/<y>`, its fields named `x` and `y`.
    fn two_fields(x: &str, y: &str, relations: [&str; 2]) -> DeductiveRule {
        let field = |the: &str| json!({ "the": format!("social/{the}"), "as": "text:", "cardinality": "many" });
        let read = |the: &str, name: &str| {
            json!({
                "assert": { "with": { "read": { "the": format!("source/{the}"), "as": "text:" } } },
                "where": { "this": { "?": { "name": "this" } }, "read": { "?": { "name": name } } }
            })
        };
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
            "deduce": { "with": { x: field(relations[0]), y: field(relations[1]) } },
            "when": [read("first", x), read("second", y)],
        }))
        .expect("descriptor parses");
        descriptor.compile().expect("rule compiles")
    }

    /// The labels a writer generates for head fields (`~0`, `~1`) are
    /// names like any other: numbering them the other way, or naming
    /// them, is one rule.
    #[dialog_common::test]
    fn it_identifies_a_rule_regardless_of_how_its_head_fields_are_numbered() {
        let relations = ["first", "second"];
        let forward = two_fields("~0", "~1", relations);
        let backward = two_fields("~1", "~0", relations);
        let named = two_fields("alpha", "beta", relations);
        assert_eq!(forward.this(), backward.this());
        assert_eq!(forward.this(), named.this());
    }

    /// Two head fields writing one relation are told apart by what they
    /// read, not by their labels, so numbering them the other way is
    /// still one rule.
    #[dialog_common::test]
    fn it_identifies_two_head_fields_on_one_relation_regardless_of_their_labels() {
        let relations = ["seen", "seen"];
        let forward = two_fields("~0", "~1", relations);
        let backward = two_fields("~1", "~0", relations);
        assert_eq!(forward.this(), backward.this());
    }

    /// Which variable reaches the head is structure, not naming:
    /// deriving the first hop is not deriving the second.
    #[dialog_common::test]
    fn it_keeps_the_head_binding_out_of_the_renaming() {
        let direct = rule(vec![knows("this", "friend"), knows("friend", "x")]);
        let indirect = rule(vec![knows("this", "x"), knows("x", "friend")]);
        assert_ne!(direct.this(), indirect.this());
    }

    /// The author's spelling is what the rule shows; the canonical one
    /// is what it hashes and stores. Decoding the stored bytes gives
    /// back the same identity, which is what the content-address check
    /// on hydration relies on, and two spellings of one rule store one
    /// body.
    #[dialog_common::test]
    fn it_stores_the_authored_spelling_under_the_canonical_identity() {
        let authored = rule(vec![knows("x", "friend"), knows("this", "x")]);
        let descriptor = authored.descriptor();
        let names: Vec<String> = descriptor
            .when
            .iter()
            .flat_map(|premise| {
                premise
                    .parameters()
                    .iter()
                    .filter_map(|(_, term)| term.name().map(String::from))
                    .collect::<Vec<_>>()
            })
            .collect();
        assert!(
            names.contains(&"x".to_string()),
            "authored name kept: {names:?}"
        );
        assert_eq!(
            serde_json::to_value(&descriptor.when[0]).unwrap()["where"]["knows"]["?"]["name"],
            "friend",
            "authored order kept"
        );
        let canonical = authored.canonical_descriptor().expect("a rule of writes");
        assert_ne!(canonical.deduce.when, descriptor.when);
        // Every variable of the head is labelled; the one entity of a
        // concept's head is named `this`.
        assert!(
            canonical.deduce.assert.iter().all(|write| {
                write.of.name() == Some("this")
                    && write
                        .variables()
                        .into_iter()
                        .all(|name| name == "this" || name.starts_with('~'))
            }),
            "the canonical head is renamed: {:?}",
            canonical.deduce.assert
        );
        let decoded = DeductiveRule::decode(&authored.encode()).expect("stored bytes decode");
        assert_eq!(decoded.this(), authored.this());
        assert_eq!(decoded.canonical_descriptor(), Some(canonical));

        let respelled = rule(vec![knows("this", "y"), knows("y", "friend")]);
        assert_eq!(respelled.encode(), authored.encode(), "one body");
    }

    /// A covering rule, which a read of a derived concept builds on every
    /// resolution and never stores, is not planned as a stored spelling,
    /// while the same body compiled by a writer is: the plan that refuses
    /// a body a reader could not load runs where a body is stored, not on
    /// the read path.
    #[dialog_common::test]
    fn a_covering_rule_built_for_a_read_is_not_planned_as_a_rule_to_store() {
        use crate::concept::descriptor::ConceptDescriptor;
        use crate::rule::stored_plans;

        let source = rule(vec![knows("x", "friend"), knows("this", "x")]);
        let concept: ConceptDescriptor = serde_json::from_value(json!({ "with": {
            "friend": { "the": "social/friend", "as": "entity:" },
            "seen": { "the": "social/seen", "as": "entity:" }
        }}))
        .expect("concept parses");

        let before = stored_plans();
        let covering = source
            .covering(&concept)
            .expect("the rule covers the concept's friend field");
        assert_eq!(stored_plans(), before, "a covering rule is not planned");

        covering
            .descriptor()
            .compile()
            .expect("the covering body compiles as a writer's rule");
        assert_eq!(
            stored_plans(),
            before + 1,
            "the same body, compiled by a writer, is respelled and planned"
        );
    }

    /// A rule whose working spelling does not plan, as a negation reading
    /// variables nothing binds does not, is refused when its writer
    /// compiles it, with the error a reader of its body would give; a
    /// rule the engine builds while it reads is not planned as one to
    /// store, so the same spelling built for a read is not refused here.
    /// No canonicalisation in this release produces such a spelling, so
    /// the test produces it (`with_unplannable_spelling`).
    #[dialog_common::test]
    fn a_rule_whose_spelling_does_not_plan_is_refused_when_its_writer_compiles_it() {
        use crate::concept::descriptor::ConceptDescriptor;
        use crate::rule::{stored_plans, with_unplannable_spelling};

        let when = vec![knows("x", "friend"), knows("this", "x")];
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
            "deduce": head("friend", "social/friend"),
            "when": when,
        }))
        .expect("descriptor parses");

        let before = stored_plans();
        let refused = with_unplannable_spelling(|| descriptor.clone().compile());
        assert!(
            matches!(&refused, Err(TypeError::RequiredBindings { .. })),
            "{refused:?}"
        );
        assert_eq!(
            stored_plans(),
            before + 1,
            "the writer's spelling is planned"
        );

        let source = descriptor.compile().expect("the rule compiles as written");
        let concept: ConceptDescriptor = serde_json::from_value(json!({ "with": {
            "friend": { "the": "social/friend", "as": "entity:" },
            "seen": { "the": "social/seen", "as": "entity:" }
        }}))
        .expect("concept parses");
        let covering = with_unplannable_spelling(|| source.covering(&concept));
        assert!(
            covering.is_some(),
            "a rule built for a read is not planned as one to store: {covering:?}"
        );
    }

    /// A stored body whose spelling does not plan, a negation reading a
    /// variable nothing binds, is refused when it is read, with the error
    /// its writer's compile gives. This is the check a commit makes of
    /// every rule body it writes (see `dialog-repository`'s
    /// `it_refuses_a_rule_body_whose_spelling_does_not_plan`).
    #[dialog_common::test]
    fn a_stored_body_whose_spelling_does_not_plan_is_refused_when_read() {
        use crate::rule::body::{BodyError, encode};

        let rule = json!({
            "deduce": head("friend", "social/friend"),
            "when": [knows("this", "friend")],
            "unless": [{
                "assert": head("knows", "social/knows"),
                "where": {
                    "this": { "?": { "name": "friend" } },
                    "knows": { "?": { "name": "stranger" } }
                }
            }]
        });
        let descriptor: DeductiveRuleDescriptor =
            serde_json::from_value(rule.clone()).expect("descriptor parses");
        let compiled = descriptor.compile();
        assert!(
            matches!(
                &compiled,
                Err(TypeError::RequiredBindings { required }) if required.contains("stranger")
            ),
            "{compiled:?}"
        );

        // The body is one concluding a concept, in the format that holds
        // such a head.
        let bytes = encode(false, &rule).expect("the body encodes");
        let read = DeductiveRule::read(&bytes);
        assert!(
            matches!(&read, Err(BodyError::IllTyped(reason)) if reason.contains("stranger")),
            "{read:?}"
        );
    }

    /// The canonical spelling is a fixed point: a rule compiled from it
    /// is the same rule, with the same canonical spelling. A stored
    /// body holds only that spelling, so this is what lets it load.
    #[dialog_common::test]
    fn it_compiles_its_canonical_spelling_to_the_same_rule() {
        let authored = rule(vec![knows("x", "friend"), knows("this", "x")]);
        let canonical = authored.canonical_descriptor().expect("a rule of writes");
        let recompiled = canonical.clone().compile().expect("canonical compiles");
        assert_eq!(recompiled.this(), authored.this());
        assert_eq!(recompiled.canonical_descriptor(), Some(canonical));
    }

    /// A rule installed into a bundle whose concept spells the same
    /// attributes under other field names is respelled onto them, so
    /// the caller's bindings reach its head.
    #[dialog_common::test]
    fn it_respells_an_installed_rule_onto_the_bundles_field_names() {
        let buddy = rule_headed("buddy", vec![knows("this", "x"), knows("x", "buddy")]);
        let friend = rule_headed("friend", vec![knows("this", "x"), knows("x", "friend")]);
        let mut bundle = ConceptRules::new(friend.conclusion());
        bundle.install(buddy.clone());
        let installed = &bundle.installed()[0];
        assert_eq!(
            installed.conclusion().with().keys().collect::<Vec<_>>(),
            vec!["friend"]
        );
        assert_eq!(installed.this(), buddy.this(), "the same rule");
        assert!(
            installed
                .analysis()
                .premises()
                .flat_map(|premise| premise
                    .parameters()
                    .iter()
                    .map(|(_, term)| term.clone())
                    .collect::<Vec<_>>())
                .any(|term| term.name() == Some("friend")),
            "the body binds the head under the bundle's name"
        );
    }

    /// A premise whose concept has a field named `a.0` beside a field `a`
    /// holding a list: the leaf's address and the list's first item's
    /// address are spelled alike, `a.0`.
    fn listed_beside_dotted(first: &str, second: &str, dotted: &str) -> DeductiveRule {
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
            "deduce": { "with": { "out": { "the": "test/out", "as": "text:" } } },
            "when": [
                {
                    "assert": { "with": {
                        "a": { "the": "test/a", "as": "composite:tuple" },
                        "a.0": { "the": "test/a0", "as": "text:" }
                    } },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "a": { "match": { "tuple": [
                            { "?": { "name": first } },
                            { "?": { "name": second } }
                        ] } },
                        "a.0": { "?": { "name": dotted } }
                    }
                },
                {
                    "assert": { "with": { "n": { "the": "test/n", "as": "text:" } } },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "n": { "?": { "name": second } }
                    }
                }
            ],
        }))
        .expect("descriptor parses");
        descriptor.compile().expect("rule compiles")
    }

    /// A rule whose premise names a field `a.0` beside a list under `a`:
    /// the concept's fields are re-keyed `#0`, `#1` before the labelling
    /// reads them, so no rule's atom holds two slots under one key, and
    /// the three spellings are three rules, each always named alike. The
    /// entities are pinned as a tuple's wire word became `tuple`, which the
    /// numbering of a rule's variables hashes; on `a48d84a2` they were `rule:AxMUyqNy7fP1e6ARBRM7wTiTkBnFhH3t3xKxqDHHorQQ`,
    /// `rule:EG8SVTdtQ1xjapfb45t6vRuPW3tF5z2nhmoP9nX2eYkM` and
    /// `rule:99NvGFqiwGvaHN5ks3kikZAmnnhVBQ5MhnqmkxQGiGzJ`.
    #[dialog_common::test]
    fn it_keeps_the_entity_of_a_rule_with_a_dotted_field_beside_a_list() {
        let cases = [
            (
                listed_beside_dotted("out", "y", "y"),
                "rule:312SzYGJe4nv3kpM13SavmFidDjdLKCX9HUL6aYtA8ho",
            ),
            (
                listed_beside_dotted("y", "out", "y"),
                "rule:2VVpeZrcztjXRtBY8SuHTesznGNsMFptA8W3S5TyopF6",
            ),
            (
                listed_beside_dotted("out", "y", "out"),
                "rule:C1D6cZA2VJYVNN4Zt9Eqtw7dV7fh8JtYueFSMe3zuLpa",
            ),
        ];
        let computed: Vec<String> = cases
            .iter()
            .map(|(rule, _)| rule.this().to_string())
            .collect();
        let pinned: Vec<String> = cases.iter().map(|(_, entity)| entity.to_string()).collect();
        assert_eq!(computed, pinned);
    }

    /// What a rule's compile costs, and how much of it the search for a
    /// premise written twice takes, for chains of 2 to 32 premises, each
    /// over its own attribute and all over one, with what comparing every
    /// pair and comparing only premises of one digest each take, which
    /// sets [`DIGESTED`](super::DIGESTED). Run by hand:
    /// `cargo test --release -p dialog-query --lib -- --ignored --nocapture
    /// measure_the_search_for_repeated_premises`.
    #[cfg(not(target_arch = "wasm32"))]
    #[dialog_common::test]
    #[ignore = "a measurement, run by hand"]
    fn measure_the_search_for_repeated_premises() {
        use std::hint::black_box;
        use std::time::Instant;

        use crate::premise::Premise;
        const ROUNDS: u32 = 200;
        for shared in [false, true] {
            for length in [2usize, 3, 4, 6, 8, 12, 16, 32] {
                let when: Vec<Value> = (0..length)
                    .map(|at| {
                        let attribute = if shared {
                            "social/knows".to_string()
                        } else {
                            format!("social/knows{at}")
                        };
                        // A chain from `this` to the head's `friend`.
                        let of = match at {
                            0 => "this".to_string(),
                            _ => format!("v{at}"),
                        };
                        let is = match at + 1 == length {
                            true => "friend".to_string(),
                            false => format!("v{}", at + 1),
                        };
                        json!({
                            "assert": head("knows", &attribute),
                            "where": {
                                "this": { "?": { "name": of } },
                                "knows": { "?": { "name": is } }
                            }
                        })
                    })
                    .collect();
                let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
                    "deduce": head("friend", "social/friend"),
                    "when": when,
                }))
                .expect("descriptor parses");
                let rule = descriptor.clone().compile().expect("rule compiles");
                let premises: Vec<Premise> = rule.analysis().premises().cloned().collect();
                let start = Instant::now();
                for _ in 0..ROUNDS {
                    black_box(descriptor.clone().compile().expect("rule compiles"));
                }
                let compile = start.elapsed() / ROUNDS;
                let start = Instant::now();
                for _ in 0..ROUNDS {
                    black_box(super::repeats(&premises).expect("compares"));
                }
                let repeats = start.elapsed() / ROUNDS;
                let start = Instant::now();
                for _ in 0..ROUNDS {
                    black_box(super::pairwise_repeats(&premises).expect("compares"));
                }
                let pairwise = start.elapsed() / ROUNDS;
                let start = Instant::now();
                for _ in 0..ROUNDS {
                    black_box(super::digested_repeats(&premises).expect("compares"));
                }
                let digested = start.elapsed() / ROUNDS;
                println!(
                    "REPEATS {} premises, {}: compile {compile:?}, repeats {repeats:?} ({:.2}%), \
                     pairwise {pairwise:?}, digested {digested:?}",
                    length,
                    if shared {
                        "one attribute"
                    } else {
                        "an attribute each"
                    },
                    100.0 * repeats.as_secs_f64() / compile.as_secs_f64()
                );
            }
        }
    }

    /// The atoms of `groups` alike branches, as in a select of concept
    /// reads: one variable `e` every branch shares, and each branch a
    /// variable of its own it uses twice, `(?e :t/v ?xi) (?xi :t/w _)`.
    fn branches(groups: usize) -> (Vec<String>, Vec<super::Atom>) {
        let mut locals = vec!["e".to_string()];
        let mut atoms = Vec::new();
        for branch in 0..groups {
            let x = format!("x{branch}");
            locals.push(x.clone());
            atoms.push(super::Atom {
                shape: b"t/v".to_vec(),
                slots: vec![("is".into(), x.clone()), ("of".into(), "e".into())],
            });
            atoms.push(super::Atom {
                shape: b"t/w".to_vec(),
                slots: vec![("of".into(), x)],
            });
        }
        (locals, atoms)
    }

    /// The labelling of `atoms`, with names by colour order and the
    /// spelling the sorted atoms under them: what a rule's labelling is,
    /// on atoms alone.
    fn label_atoms(locals: &[String], atoms: &[super::Atom]) -> Option<BTreeMap<String, String>> {
        let name = |classes: &[Vec<String>]| -> Result<BTreeMap<String, String>, ()> {
            Ok(classes
                .iter()
                .flatten()
                .enumerate()
                .map(|(at, local)| (local.clone(), format!("v{at:04}")))
                .collect())
        };
        let spell = |names: &BTreeMap<String, String>| -> Result<Vec<u8>, ()> {
            let mut spelled: Vec<Vec<u8>> = atoms
                .iter()
                .map(|atom| {
                    let mut bytes = atom.shape.clone();
                    for (key, local) in &atom.slots {
                        bytes.push(b'|');
                        bytes.extend_from_slice(key.as_bytes());
                        bytes.push(b'=');
                        bytes.extend_from_slice(names[local].as_bytes());
                    }
                    bytes
                })
                .collect();
            spelled.sort();
            Ok(spelled.join(&b';'))
        };
        super::labelling(locals, atoms, name, spell).expect("no error")
    }

    /// Random atoms over a few shapes and variables, many of them alike
    /// up to renaming, labelled with every [`orbit`](super::orbit) answer
    /// checked against following the symmetries one by one: the orbits
    /// decide as the search did before them, so they label every body as
    /// it was labelled, and its identity does not move.
    #[dialog_common::test]
    fn orbits_answer_as_following_the_symmetries_on_random_atoms() {
        let mut state: u64 = 0x2545_f491_4f6c_dd1d;
        let mut next = |bound: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % bound as u64) as usize
        };
        let shapes: [&[u8]; 3] = [b"a", b"b", b"c"];
        for _ in 0..300 {
            let count = 2 + next(6);
            let locals: Vec<String> = (0..count).map(|at| format!("x{at}")).collect();
            let mut atoms = Vec::new();
            // A few branches written alike, then some atoms at random.
            let template = 1 + next(3);
            for branch in 0..count / 2 {
                for step in 0..template {
                    atoms.push(super::Atom {
                        shape: shapes[step % 3].to_vec(),
                        slots: vec![
                            ("of".into(), locals[branch].clone()),
                            ("is".into(), locals[(branch + count / 2) % count].clone()),
                        ],
                    });
                }
            }
            for _ in 0..next(4) {
                atoms.push(super::Atom {
                    shape: shapes[next(3)].to_vec(),
                    slots: vec![
                        ("of".into(), locals[next(count)].clone()),
                        ("is".into(), locals[next(count)].clone()),
                    ],
                });
            }
            let labelled = label_atoms(&locals, &atoms);
            // One body written in another order is labelled alike.
            atoms.reverse();
            assert_eq!(label_atoms(&locals, &atoms).is_some(), labelled.is_some());
        }
    }

    /// How long compiling a rule of `n` alike branches takes, each
    /// `(?e :t/v ?xi) (?xi :t/w ?yi)` with `?yi` used once: the shape of a
    /// select of `n` concept reads (#1186). Run by hand:
    /// `cargo test --release -p dialog-query --lib -- --ignored --nocapture
    /// measure_compiling_alike_branches`.
    #[cfg(not(target_arch = "wasm32"))]
    #[dialog_common::test]
    #[ignore = "a measurement, run by hand"]
    fn measure_compiling_alike_branches() {
        super::CROSS_CHECK.with(|check| check.set(false));
        for count in [20usize, 40, 80, 160, 320] {
            // The first branch's variable is the head's field.
            let name = |branch: usize| match branch {
                0 => "v".to_string(),
                _ => format!("x{branch}"),
            };
            let mut when = Vec::new();
            for branch in 0..count {
                when.push(json!({
                    "assert": head("v", "t/v"),
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "v": { "?": { "name": name(branch) } }
                    }
                }));
                when.push(json!({
                    "assert": head("w", "t/w"),
                    "where": {
                        "this": { "?": { "name": name(branch) } },
                        "w": { "?": { "name": format!("y{branch}") } }
                    }
                }));
            }
            let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
                "deduce": head("v", "out/v"),
                "when": when,
            }))
            .expect("descriptor parses");
            super::ORBIT_WORK.with(|work| work.set(0));
            let start = Instant::now();
            let rule = descriptor.compile().expect("rule compiles");
            let took = start.elapsed();
            eprintln!(
                "alike branches {count}: compile {took:?}, orbit work {}, {}",
                super::ORBIT_WORK.with(Cell::get),
                rule.this()
            );
        }
        super::CROSS_CHECK.with(|check| check.set(true));
    }

    /// The work of the search's symmetry bookkeeping grows about as the
    /// square of the number of alike branches, not as its fifth power: a
    /// select of 160 concept reads took minutes to label (#1186).
    #[dialog_common::test]
    fn the_orbit_work_of_alike_branches_grows_about_quadratically() {
        super::CROSS_CHECK.with(|check| check.set(false));
        let mut work = Vec::new();
        for groups in [40, 80, 160] {
            let (locals, atoms) = branches(groups);
            super::ORBIT_WORK.with(|work| work.set(0));
            // Wall time only where a clock runs: the work counted below
            // is the same on every target.
            #[cfg(not(target_arch = "wasm32"))]
            let started = Instant::now();
            assert!(label_atoms(&locals, &atoms).is_some(), "{groups} label");
            #[cfg(not(target_arch = "wasm32"))]
            {
                let took = started.elapsed();
                assert!(
                    took < Duration::from_secs(120),
                    "{groups} alike branches took {took:?}"
                );
            }
            work.push(super::ORBIT_WORK.with(Cell::get));
        }
        super::CROSS_CHECK.with(|check| check.set(true));
        // Doubling the branches at most about quadruples the work, where
        // following each symmetry for each member multiplied it by about
        // forty.
        eprintln!("orbit work at 40, 80 and 160 alike branches: {work:?}");
        for pair in work.windows(2) {
            assert!(pair[1] <= pair[0] * 6, "work {work:?}");
        }
    }
}
