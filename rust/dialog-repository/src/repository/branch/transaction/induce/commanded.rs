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

use std::collections::BTreeSet;

use dialog_corpus::{Changes, Entity, Relation, Value};
use dialog_query::rule::statement::{Reach, direct_reach};
use dialog_query::{Any, InductiveRule, Match, Premise, Proposition, Term};

use crate::placement::{channel_layer, is_channel};
use crate::stack::effect::{invoked_attr, is_lifecycle, is_tick};

/// The rows of the author's commands a round reads.
#[derive(Default)]
pub(super) struct Commanded {
    rows: BTreeSet<(Entity, Relation)>,
    /// What deductive rules conclude of what the rows write.
    derived: BTreeSet<Reach>,
}

impl Commanded {
    /// Those `sent` carries: its rows in the loopback or another channel.
    pub(super) fn of(sent: &Changes) -> Self {
        let mut rows = BTreeSet::new();
        let shares = sent
            .iter_in()
            .filter(|(layer, ..)| is_channel(layer))
            .map(|(_, of, the, change)| (of, the, change));
        for (of, the, change) in sent.iter().chain(shares) {
            if change.asserted().is_some() && !is_lifecycle(the) && !is_tick(of) {
                rows.insert((of.clone(), the.clone()));
                rows.insert((of.clone(), invoked_attr()));
            }
        }
        Commanded {
            rows,
            derived: BTreeSet::new(),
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
        let analysis = rule.analysis();
        let premises = match &analysis.authored {
            Some(authored) => &authored.premises,
            None => &analysis.premises,
        };
        let mut read = premises.iter().filter_map(|premise| match premise {
            Premise::Assert(proposition) => Some(proposition),
            Premise::Unless(_) => None,
        });
        read.any(|premise| self.read_by(premise, matched))
    }

    fn read_by(&self, premise: &Proposition, matched: &Match) -> bool {
        match premise {
            Proposition::Concept(query) => {
                let of = query.terms.get("this").and_then(|of| entity(matched, of));
                query.predicate.with().iter().any(|(_, field)| {
                    let field = field.descriptor();
                    let layer = field.layer().map(Term::<Any>::from);
                    self.holds(&Reach::of(field.the()), of.as_ref(), layer.as_ref())
                })
            }
            Proposition::Attribute(query) => direct_reach(premise).is_some_and(|the| {
                let of = entity(matched, &Term::<Any>::from(query.of()));
                let layer = Term::<Any>::from(query.layer());
                self.holds(&the, of.as_ref(), Some(&layer))
            }),
            // A read that finds nothing is met all the same, so it is asked
            // of the entity it names, as the others are.
            Proposition::OptionalAttribute(query) => direct_reach(premise).is_some_and(|the| {
                let of = entity(matched, &Term::<Any>::from(query.of()));
                let layer = Term::<Any>::from(query.query().layer());
                self.holds(&the, of.as_ref(), Some(&layer))
            }),
            _ => direct_reach(premise).is_some_and(|the| self.holds(&the, None, None)),
        }
    }

    /// Whether a row is of `the`, of the entity `of` where the premise says
    /// one, in a layer it reads.
    fn holds(&self, the: &Reach, of: Option<&Entity>, layer: Option<&Term<Any>>) -> bool {
        if let Some(Term::Constant(Value::Entity(layer))) = layer
            && *layer != channel_layer()
            && !is_channel(layer)
        {
            return false;
        }
        self.derived.iter().any(|derived| derived.overlaps(the))
            || (self.rows.iter())
                .any(|(at, wrote)| of.is_none_or(|of| of == at) && the.covers(wrote))
    }
}

/// The entity `term` is in `matched`; `None` for a blank.
fn entity(matched: &Match, term: &Term<Any>) -> Option<Entity> {
    Entity::try_from(matched.lookup(term).ok()?.content().ok()?).ok()
}
