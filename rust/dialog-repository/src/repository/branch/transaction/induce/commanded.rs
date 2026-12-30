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
    Any, AttributeDescriptor, ConceptQuery, InductiveRule, Match, Premise, Proposition, Term,
};
use hashbrown::HashSet;

use crate::placement::{channel_layer, is_channel};
use crate::stack::effect::{invoked_attr, is_lifecycle, is_tick};

/// The rows of the author's commands a round reads.
#[derive(Default)]
pub(super) struct Commanded {
    rows: BTreeSet<(Entity, Relation)>,
    /// What deductive rules conclude of what the rows write.
    derived: BTreeSet<Reach>,
    /// The values and entities of the rows.
    values: HashSet<Value>,
    /// Those of them that a rule handing the rows on took from stored facts.
    stored: HashSet<Value>,
}

/// How a premise reads the rows.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Reading {
    /// Not at all.
    Not,
    /// As what a deductive rule concludes of them, of a stored fact as well
    /// perhaps.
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
                values.insert(value.clone());
                values.insert(Value::Entity(of.clone()));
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

    /// Count a premise over any of `derived` as one that reads the rows.
    pub(super) fn deriving(&mut self, derived: BTreeSet<Reach>) {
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
        let mut made = Vec::new();
        for premise in asserted(rule) {
            let read = premise.parameters();
            let variables = read
                .iter()
                .filter_map(|(slot, term)| Some((slot, term.name()?.to_string())));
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
                let sent = match (reading, value(matched, &name)) {
                    (Reading::Not, _) => false,
                    (Reading::Rows, value) => {
                        value.is_none_or(|value| !self.stored.contains(&value))
                    }
                    (Reading::Derived, value) => value.is_some_and(|value| {
                        self.values.contains(&value) && !self.stored.contains(&value)
                    }),
                };
                match sent {
                    true => given.insert(name),
                    false => kept.insert(name),
                };
            }
        }
        kept.retain(|name| !given.contains(name));
        let bound: BTreeSet<String> = given.union(&kept).cloned().collect();
        loop {
            let before = kept.len();
            for names in &made {
                if names.iter().any(|name| kept.contains(name)) {
                    kept.extend(names.iter().filter(|name| !bound.contains(*name)).cloned());
                }
            }
            if kept.len() == before {
                return kept;
            }
        }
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
    /// one, in a layer it reads.
    fn holds(&self, the: &Reach, of: Option<&Entity>, layer: Option<&Term<Any>>) -> Reading {
        if let Some(Term::Constant(Value::Entity(layer))) = layer
            && *layer != channel_layer()
            && !is_channel(layer)
        {
            return Reading::Not;
        }
        let mut rows = self.rows.iter();
        if rows.any(|(at, wrote)| of.is_none_or(|of| of == at) && the.covers(wrote)) {
            Reading::Rows
        } else if self.derived.iter().any(|derived| derived.overlaps(the)) {
            Reading::Derived
        } else {
            Reading::Not
        }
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
