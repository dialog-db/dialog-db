//! Which of the slots that share a key belong together ([`Together`]).

use dialog_common::{Arrange as _, Gather as _};
use std::collections::{BTreeMap, BTreeSet};

use super::{Atom, HOLE, Rename, encode, labelling, rename_term};
use crate::attribute::The;
use crate::concept::query::ConceptQuery;
use crate::error::TypeError;
use crate::negation::Negation;
use crate::pattern::Pattern;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::term::Term;
use crate::types::Any;

/// What the slots of an atom don't say by themselves: which of those that
/// share a key belong together.
///
/// Slots only their variables tell apart share a key, so that no name decides
/// which is the first. In `#{[?a ?b] [?c ?d]}` the variables `?a` and `?c`
/// share one, and `?b` and `?d` another, and the four slots alone would read
/// the same of `#{[?a ?d] [?c ?b]}`. Two fields of one concept that read alike
/// are the same case. So each such part is an atom of its own, and holds a
/// variable made for it, which the atom it is a part of holds as well.
///
/// Nothing is made where each part holds one variable, since its slot says all
/// there is.
pub(super) struct Together {
    /// What the made variables begin with, and no other does.
    prefix: String,
    made: Vec<String>,
    atoms: Vec<Atom>,
}

/// The slots of an atom: a key and a variable each.
type Slots = Vec<(String, String)>;

/// A part of a pattern, as [`Placed`](crate::pattern::Placed) names it.
type Part<'a> = (&'a str, usize);

impl Together {
    /// With nothing made yet, beside the variables `locals`.
    pub fn beside(locals: &[String]) -> Self {
        let mut prefix = String::from("\0");
        while locals.iter().any(|local| local.starts_with(&prefix)) {
            prefix.push('\0');
        }
        Self {
            prefix,
            made: Vec::new(),
            atoms: Vec::new(),
        }
    }

    /// Whether `name` is a variable made here.
    pub fn is_made(&self, name: &str) -> bool {
        name.starts_with(&self.prefix)
    }

    /// The atoms made.
    pub fn atoms(&self) -> &[Atom] {
        &self.atoms
    }

    /// The variables `locals` in the order [`labelling`] gives them, with what
    /// was made here beside `atoms`.
    pub fn order(&self, locals: &[String], atoms: &[Atom]) -> Option<Vec<String>> {
        if self.made.is_empty() {
            return labelling(locals, atoms);
        }
        let mut order = labelling(
            &[locals, &self.made].concat(),
            &[atoms, &self.atoms].concat(),
        )?;
        order.retain(|name| !self.is_made(name));
        Some(order)
    }

    /// Add to `slots`, those of `premise`, what tells the parts of its patterns
    /// together, and its fields where several are of one of `classes`.
    pub fn premise(
        &mut self,
        premise: &Premise,
        classes: Option<&Rename>,
        slots: &mut Slots,
    ) -> Result<(), TypeError> {
        let parameters = premise.parameters();
        // Nearly every premise is of neither kind.
        if classes.is_none() && !parameters.has_shapes() {
            return Ok(());
        }
        let mut parts = BTreeMap::new();
        if parameters.has_shapes() {
            for (name, _) in parameters.iter() {
                if let Some(pattern) = parameters.shape(name) {
                    let class = classes.and_then(|classes| classes.get(name));
                    let made = self.pattern(class.unwrap_or(name), pattern, slots)?;
                    parts.insert(name.clone(), made);
                }
            }
        }
        let (Premise::Assert(proposition) | Premise::Unless(Negation(proposition))) = premise;
        if let (Proposition::Concept(query), Some(classes)) = (proposition, classes) {
            self.fields(query, classes, &parts, slots);
        }
        slots.arrange();
        Ok(())
    }

    /// Add to `slots`, those of an atom that holds `pattern` under `key`, a
    /// variable for each part of a built set that shares its places with
    /// another. They are given back as well.
    pub fn pattern(
        &mut self,
        key: &str,
        pattern: &Pattern,
        slots: &mut Slots,
    ) -> Result<Vec<String>, TypeError> {
        if let Pattern::Term(_) = pattern {
            return Ok(Vec::new());
        }
        let placed = pattern.placed();
        // The parts of each kind, and of each part the slots of its leaves.
        let mut kinds: BTreeMap<&str, BTreeSet<usize>> = BTreeMap::new();
        let mut parts: BTreeMap<Part<'_>, (Option<Part<'_>>, Slots)> = BTreeMap::new();
        for leaf in &placed {
            let Some(name) = leaf.term.name() else {
                continue;
            };
            let mut around = None;
            for (within, part) in &leaf.parts {
                kinds.entry(within).or_default().insert(*part);
                let part = (within.as_str(), *part);
                let (_, held) = parts.entry(part).or_insert((around, Slots::new()));
                held.push((
                    format!("{} {}", leaf.place, typed(leaf.term)?),
                    name.to_string(),
                ));
                around = Some(part);
            }
        }
        let alike = |within: &str| kinds.get(within).is_some_and(|parts| parts.len() > 1);
        let mut said: BTreeMap<&str, &str> = BTreeMap::new();
        let needed = parts.iter().any(|((within, _), (_, held))| {
            alike(within)
                && (held.len() > 1
                    || held
                        .iter()
                        .any(|(key, _)| *said.entry(within).or_insert(key) != key))
        });
        if !needed {
            return Ok(Vec::new());
        }
        let mut called: BTreeMap<Part<'_>, String> = BTreeMap::new();
        // What a part begins with begins what those inside it do, so it comes
        // before them.
        for (part, (around, mut held)) in parts {
            let (within, _) = part;
            if !alike(within) {
                continue;
            }
            let own = self.variable();
            slots.push((format!("part {key}.{within}"), own.clone()));
            held.push(("part".to_string(), own.clone()));
            if let Some(around) = around.and_then(|around| called.get(&around)) {
                held.push(("around".to_string(), around.clone()));
            }
            self.atom(format!("part {within}"), held);
            called.insert(part, own);
        }
        Ok(called.into_values().collect())
    }

    /// Add to `slots`, those of a premise that reads `query`, a variable for
    /// each of its fields and layer slots, where some of one class hold more
    /// than one variable. `parts` are those made for the pattern each is bound
    /// to.
    fn fields(
        &mut self,
        query: &ConceptQuery,
        classes: &Rename,
        parts: &BTreeMap<String, Vec<String>>,
        slots: &mut Slots,
    ) {
        // What the parameter `name` holds, each under `key`.
        let bound = |key: &str, name: &str| -> Slots {
            let own = |term: &Term<Any>| Some(term.name()?.to_string());
            let mut held: Slots = match query.terms.shape(name) {
                Some(pattern) => {
                    let places = pattern.places().into_iter();
                    places
                        .filter_map(|(place, term)| Some((format!("{key}.{place}"), own(term)?)))
                        .collect()
                }
                None => {
                    let name = query.terms.get(name).and_then(own);
                    name.map(|name| (key.to_string(), name))
                        .into_iter()
                        .collect()
                }
            };
            for part in parts.get(name).into_iter().flatten() {
                held.push((format!("{key} part"), part.clone()));
            }
            held
        };
        let mut fields: BTreeMap<&str, (Slots, Option<&str>)> = BTreeMap::new();
        let mut count: BTreeMap<&str, usize> = BTreeMap::new();
        for (field, descriptor) in query.predicate.with().iter() {
            let mut held = bound("is", field);
            if matches!(descriptor.the(), The::Collection { .. }) {
                held.extend(bound("key", &The::key_operand(field)));
            }
            let layer = descriptor.descriptor().layer().and_then(Term::name);
            fields.insert(field, (held, layer));
            if let Some(class) = classes.get(field) {
                *count.entry(class).or_default() += 1;
            }
        }
        let class = |name: &str| classes.get(name).map(String::as_str).unwrap_or_default();
        let needed = fields.iter().any(|(field, (held, layer))| {
            count.get(class(field)).is_some_and(|count| *count > 1)
                && held.len() + usize::from(layer.is_some()) > 1
        });
        if !needed {
            return;
        }
        let called: BTreeMap<&str, String> = fields
            .keys()
            .map(|field| (*field, self.variable()))
            .gather();
        let mut layers: BTreeMap<&str, String> = BTreeMap::new();
        for (field, (mut held, layer)) in fields {
            let own = called[field].clone();
            slots.push(("field".to_string(), own.clone()));
            held.push(("field".to_string(), own));
            if let Some(layer) = layer {
                // A layer named like a parameter of a field is that
                // parameter.
                let keyed = called
                    .iter()
                    .find(|(field, _)| The::key_operand(field) == layer);
                held.push(match (called.get(layer), keyed) {
                    (Some(other), _) => ("in value".to_string(), other.clone()),
                    (None, Some((_, other))) => ("in key".to_string(), other.clone()),
                    (None, None) => {
                        let slot = layers.entry(layer).or_insert_with(|| self.variable());
                        ("in".to_string(), slot.clone())
                    }
                });
            }
            self.atom(format!("field {}", class(field)), held);
        }
        for (layer, own) in layers {
            slots.push(("layer".to_string(), own.clone()));
            let mut held = bound("is", layer);
            held.push(("layer".to_string(), own));
            self.atom(format!("layer {}", class(layer)), held);
        }
    }

    fn variable(&mut self) -> String {
        let name = format!("{}{}", self.prefix, self.made.len());
        self.made.push(name.clone());
        name
    }

    fn atom(&mut self, shape: String, mut slots: Slots) {
        slots.arrange();
        self.atoms.push(Atom {
            shape: shape.into_bytes(),
            slots,
        });
    }
}

/// What `term`, a variable, is but for its name.
fn typed(term: &Term<Any>) -> Result<String, TypeError> {
    let holes: Rename = term
        .name()
        .map(|name| (name.to_string(), HOLE.to_string()))
        .into_iter()
        .collect();
    let bytes = encode(&rename_term(term, &holes))?;
    Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}
