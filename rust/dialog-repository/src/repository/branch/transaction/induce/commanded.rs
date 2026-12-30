//! Which of a round's matches answer a command the commit's author sent.
//!
//! What a rule makes of a save never fails it, since the rule may be one a peer
//! wrote: a match that cannot be written is set aside, and the save it came
//! with lands. A command is not a save. Its author asked for all that the
//! rules make of it, and is there to be told, so a match that answers one and
//! cannot be written refuses the commit
//! ([`CommitError::CommandUnanswered`](crate::CommitError::CommandUnanswered)).
//! To land the rest would take a value out of one place and put it in none.
//!
//! A match answers a command where a premise of its rule reads a row of the
//! command: one the author sent, or one a rule made of it in the round before.
//! A match over the facts a command left in the store answers none, though it
//! came of one: were it to refuse, a peer's rule over each new note would keep
//! a person from adding notes by a command. Nor does one over what another
//! channel brought, or over the rows that say what became of a command.
//!
//! Even a match that answers a command refuses only for a key or a layer that
//! the command gives or the rule says ([`Commanded::gives`]). One that a stored
//! fact gives may be a peer's, which would stop a person's command through a
//! rule that is right, so the match is set aside for it as in a save.

use std::collections::BTreeSet;

use dialog_corpus::{Changes, Entity, Relation, Value};
use dialog_query::rule::statement::{Reach, direct_reach};
use dialog_query::{
    Any, AttributeDescriptor, ConceptQuery, DeductiveRule, InductiveRule, Match, Premise,
    Proposition, Term,
};
use hashbrown::HashSet;

use crate::placement::{channel_layer, is_channel};
use crate::stack::effect::{invoked_attr, is_lifecycle, is_tick};

/// The rows of the author's commands a round reads.
#[derive(Default)]
pub(super) struct Commanded {
    rows: BTreeSet<(Entity, Relation)>,
    /// What deductive rules conclude of what the rows write, and of nothing
    /// stored.
    derived: BTreeSet<Reach>,
    /// The values and entities of the rows, those inside a composite too.
    values: HashSet<Value>,
    /// Those of them that a rule handing the rows on took from stored facts.
    stored: HashSet<Value>,
}

/// How a premise reads the rows.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Reading {
    /// Not at all.
    Not,
    /// As what a deductive rule concludes of them. A match may meet one that was
    /// concluded of a command before.
    Derived,
    /// Themselves.
    Rows,
}

impl Commanded {
    /// Those `sent` carries: its rows in the loopback or another channel.
    pub(super) fn of(sent: &Changes) -> Self {
        let mut rows = BTreeSet::new();
        let mut values = HashSet::new();
        let shares = sent
            .iter_in()
            .filter(|(layer, ..)| is_channel(layer))
            .map(|(_, of, the, change)| (of, the, change));
        for (of, the, change) in sent.iter().chain(shares) {
            if let Some(value) = change.asserted()
                && !is_lifecycle(the)
                && !is_tick(of)
            {
                values.insert(Value::Entity(of.clone()));
                hold(&mut values, value.clone());
                rows.insert((of.clone(), the.clone()));
                rows.insert((of.clone(), invoked_attr()));
            }
        }
        Commanded {
            rows,
            derived: BTreeSet::new(),
            values,
            stored: HashSet::new(),
        }
    }

    /// Those a round hands on in `sent`, whose values among `stored` its rules
    /// took from stored facts.
    pub(super) fn handed(sent: &Changes, stored: HashSet<Value>) -> Self {
        Commanded {
            stored,
            ..Commanded::of(sent)
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// The relations the rows write.
    pub(super) fn relations(&self) -> BTreeSet<Reach> {
        let relations = self.rows.iter().map(|(_, the)| the.clone());
        relations.map(Reach::Relation).collect()
    }

    /// Count a premise over what `bodies`, the deductive rules that follow from
    /// the rows, conclude as one that reads the rows. Only over what is
    /// concluded of commands alone: of one that joins a stored fact to a
    /// command, nothing in a match says which gave what.
    pub(super) fn deriving(&mut self, bodies: &[DeductiveRule]) {
        let sent = self.relations();
        let concluded = |body: &DeductiveRule| -> BTreeSet<Reach> {
            let fields = body.conclusion().with().iter();
            fields
                .map(|(_, field)| Reach::of(field.descriptor().the()))
                .collect()
        };
        let mut derived: BTreeSet<Reach> = bodies.iter().flat_map(concluded).collect();
        loop {
            let before = derived.len();
            for body in bodies {
                if !of_commands(body, &sent, &derived) {
                    let joined = concluded(body);
                    derived.retain(|reach| !joined.iter().any(|other| other.overlaps(reach)));
                }
            }
            if derived.len() == before {
                break;
            }
        }
        self.derived = derived;
    }

    /// Whether `matched`, a match of `rule`, answers one of the commands.
    pub(super) fn answered_by(&self, rule: &InductiveRule, matched: &Match) -> bool {
        let mut read = asserted(rule);
        read.any(|premise| self.read_by(premise, matched) != Reading::Not)
    }

    /// Whether what `term` is in `matched`, a match of `rule` that answers a
    /// command, comes of the command or is written in the rule, and of no
    /// stored fact.
    pub(super) fn gives(&self, rule: &InductiveRule, matched: &Match, term: &Term<Any>) -> bool {
        match term.name() {
            Some(name) => !self.kept(rule, matched).contains(name),
            None => true,
        }
    }

    /// The variables of `rule` that a stored fact gives `matched`: each that a
    /// premise over stored facts binds and none over the commands does, and
    /// what a formula or an equality makes of one.
    pub(super) fn kept(&self, rule: &InductiveRule, matched: &Match) -> BTreeSet<String> {
        let mut given = BTreeSet::new();
        let mut kept = BTreeSet::new();
        // Of those, what a premise over a conclusion binds: a record it
        // concludes may hold the command's value beside a stored one.
        let mut concluded = BTreeSet::new();
        let mut made = Vec::new();
        for premise in asserted(rule) {
            let read = premise.parameters();
            let terms = read.iter().map(|(slot, term)| (slot, term.name()));
            let inside = read.shapes().flat_map(|(slot, shape)| {
                let names = shape.variables().into_iter();
                names.map(move |name| (slot, Some(name)))
            });
            let variables = terms
                .chain(inside)
                .filter_map(|(slot, name)| Some((slot, name?.to_string())));
            if matches!(
                premise,
                Proposition::Formula(_) | Proposition::Constraint(_)
            ) {
                made.push(variables.map(|(_, name)| name).collect::<Vec<_>>());
                continue;
            }
            let whole = self.read_by(premise, matched);
            for (slot, name) in variables {
                let reading = match premise {
                    Proposition::Concept(query) => self.read_at(query, slot, matched, whole),
                    _ => whole,
                };
                let value = value(matched, &name);
                let sent = match reading {
                    Reading::Not => false,
                    Reading::Rows => value.is_none_or(|value| !self.stored.contains(&value)),
                    Reading::Derived => value.is_some_and(|value| self.carries(&value)),
                };
                if sent {
                    given.insert(name);
                    continue;
                }
                if reading == Reading::Derived {
                    concluded.insert(name.clone());
                }
                kept.insert(name);
            }
        }
        kept.retain(|name| !given.contains(name));
        let bound: BTreeSet<String> = given.union(&kept).cloned().collect();
        // What a rule before put in a command from a stored fact is stored
        // still, taken out of a record of it as well.
        for name in made.iter().flatten().filter(|name| !bound.contains(*name)) {
            if value(matched, name).is_some_and(|value| self.stored.contains(&value)) {
                kept.insert(name.clone());
            }
        }
        loop {
            let before = kept.len();
            for names in &made {
                let of: Vec<_> = names.iter().filter(|name| kept.contains(*name)).collect();
                if of.is_empty() {
                    continue;
                }
                let of_conclusion = of.iter().all(|name| concluded.contains(*name));
                for name in names.iter().filter(|name| !bound.contains(*name)) {
                    let carried = || value(matched, name).is_some_and(|value| self.carries(&value));
                    if of_conclusion && carried() {
                        continue;
                    }
                    if of_conclusion {
                        concluded.insert(name.clone());
                    }
                    kept.insert(name.clone());
                }
            }
            if kept.len() == before {
                return kept;
            }
        }
    }

    /// Whether the author's command itself holds `value`.
    fn carries(&self, value: &Value) -> bool {
        self.values.contains(value) && !self.stored.contains(value)
    }

    /// How `premise` reads the rows in `matched`: the nearest of its fields.
    fn read_by(&self, premise: &Proposition, matched: &Match) -> Reading {
        match premise {
            Proposition::Concept(query) => {
                let of = query.terms.get("this").and_then(|of| entity(matched, of));
                let fields = query.predicate.with().iter();
                fields
                    .map(|(_, field)| self.read_field(field.descriptor(), of.as_ref()))
                    .max()
                    .unwrap_or(Reading::Not)
            }
            Proposition::Attribute(query) => direct_reach(premise).map_or(Reading::Not, |the| {
                let of = entity(matched, &Term::<Any>::from(query.of()));
                let layer = Term::<Any>::from(query.layer());
                self.holds(&the, of.as_ref(), Some(&layer))
            }),
            // A read that finds nothing is met all the same, so it is asked
            // of the entity it names, as the others are.
            Proposition::OptionalAttribute(query) => {
                direct_reach(premise).map_or(Reading::Not, |the| {
                    let of = entity(matched, &Term::<Any>::from(query.of()));
                    let layer = Term::<Any>::from(query.query().layer());
                    self.holds(&the, of.as_ref(), Some(&layer))
                })
            }
            _ => direct_reach(premise).map_or(Reading::Not, |the| self.holds(&the, None, None)),
        }
    }

    /// How `query` reads the rows for its operand `slot`: a field's as the
    /// field is read, and any other, the entity, as the `whole` of it is.
    fn read_at(
        &self,
        query: &ConceptQuery,
        slot: &str,
        matched: &Match,
        whole: Reading,
    ) -> Reading {
        let mut fields = query.predicate.with().iter();
        let field = fields.find(|(name, _)| {
            let rest = slot.strip_prefix(*name);
            rest.is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
        });
        match field {
            Some((_, field)) => {
                let of = query.terms.get("this").and_then(|of| entity(matched, of));
                self.read_field(field.descriptor(), of.as_ref())
            }
            None => whole,
        }
    }

    fn read_field(&self, field: &AttributeDescriptor, of: Option<&Entity>) -> Reading {
        let layer = field.layer().map(Term::<Any>::from);
        self.holds(&Reach::of(field.the()), of, layer.as_ref())
    }

    /// Whether a row is of `the`, of the entity `of` where the premise says
    /// one, in a layer it reads. What a rule concludes of a row is read in the
    /// layer the premise reads, whichever that is, not in the row's channel.
    fn holds(&self, the: &Reach, of: Option<&Entity>, layer: Option<&Term<Any>>) -> Reading {
        let mut rows = self.rows.iter();
        if !elsewhere(layer)
            && rows.any(|(at, wrote)| of.is_none_or(|of| of == at) && the.covers(wrote))
        {
            Reading::Rows
        } else if self.derived.iter().any(|derived| derived.overlaps(the)) {
            Reading::Derived
        } else {
            Reading::Not
        }
    }
}

/// Whether every fact `body` meets is a row of a command, of the relations
/// `sent`, or concluded of such rows alone, of those `derived`.
fn of_commands(body: &DeductiveRule, sent: &BTreeSet<Reach>, derived: &BTreeSet<Reach>) -> bool {
    let is = |the: Reach, layer: Option<Term<Any>>| {
        let of = |known: &BTreeSet<Reach>| known.iter().any(|known| known.overlaps(&the));
        of(derived) || (of(sent) && !elsewhere(layer.as_ref()))
    };
    let mut premises = body.analysis().premises.iter();
    premises.all(|premise| match premise {
        Premise::Unless(_)
        | Premise::Assert(Proposition::Formula(_) | Proposition::Constraint(_)) => true,
        Premise::Assert(Proposition::Concept(query)) => {
            query.predicate.with().iter().all(|(_, field)| {
                let field = field.descriptor();
                is(Reach::of(field.the()), field.layer().map(Term::<Any>::from))
            })
        }
        Premise::Assert(premise) => {
            let layer = match premise {
                Proposition::Attribute(query) => Some(Term::<Any>::from(query.layer())),
                Proposition::OptionalAttribute(query) => {
                    Some(Term::<Any>::from(query.query().layer()))
                }
                _ => None,
            };
            direct_reach(premise).is_some_and(|the| is(the, layer))
        }
    })
}

/// Whether `layer` is one that holds no command.
fn elsewhere(layer: Option<&Term<Any>>) -> bool {
    matches!(
        layer,
        Some(Term::Constant(Value::Entity(layer)))
            if *layer != channel_layer() && !is_channel(layer)
    )
}

/// Adds `value` to `values`, and each value a composite holds.
fn hold(values: &mut HashSet<Value>, value: Value) {
    let mut parts = vec![value];
    while let Some(part) = parts.pop() {
        if let Value::Composite(composite) = &part {
            match composite.is_map() {
                true => parts.extend(composite.entries().map(|(_, value)| value)),
                false => parts.extend(composite.items()),
            }
        }
        values.insert(part);
    }
}

/// The premises of `rule` a match meets, under the names a match binds.
fn asserted(rule: &InductiveRule) -> impl Iterator<Item = &Proposition> {
    let premises = rule.analysis().premises.iter();
    premises.filter_map(|premise| match premise {
        Premise::Assert(proposition) => Some(proposition),
        Premise::Unless(_) => None,
    })
}

/// What the variable `name` is in `matched`.
fn value(matched: &Match, name: &str) -> Option<Value> {
    matched.lookup(&Term::<Any>::var(name)).ok()?.content().ok()
}

/// The entity `term` is in `matched`; `None` for a blank.
fn entity(matched: &Match, term: &Term<Any>) -> Option<Entity> {
    Entity::try_from(matched.lookup(term).ok()?.content().ok()?).ok()
}
