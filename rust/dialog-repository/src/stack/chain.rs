//! What one chain of effects has asked and been told.
//!
//! An [`Effect`](crate::Effect)'s answer dispatch may land commands of its
//! own, whose effect is the next step of the chain. A rule decides which, and
//! a rule may be one a peer wrote, so a chain has to end whatever its rules
//! say. A [`Chain`] goes from each step to the next and sees to it, for the
//! commands Dialog answers itself:
//!
//! - A node command is not performed again where it could only give the answer
//!   it gave: a fetch of a node the chain has asked for, or a probe of one it
//!   has probed and not fetched since. A tree of any depth is walked, since
//!   each step of a walk asks for another node.
//! - A chain in which no provider of the host's takes part is
//!   [`MAX_STEPS`] steps at most, and rules may invoke [`MAX_COMMANDS`]
//!   commands in one that no provider of the host's claims. The first command
//!   to ask for a node is not counted, so a walk may be of any size.
//!
//! A command the host invokes begins a chain of its own, which remembers
//! nothing of the ones before it.

use std::collections::BTreeSet;

use dialog_corpus::Entity;

/// The most steps a chain runs in which no provider but Dialog's own claims a
/// command. What a memory of nodes does not end stops here: a command nobody
/// claims, invoked again for each `dialog.command/unhandled`, or the root of a
/// branch the chain itself commits to, which is another at each step.
///
/// A walk that asks for all the children of a node together takes a step for
/// each level of the tree, so no tree is too large for it. One that goes from
/// node to node, a step for each, is cut short after this many.
pub const MAX_STEPS: u32 = 1024;

/// The most commands rules invoke in one chain that no provider of the host's
/// claims, the first to ask for each node aside. A rule that answers each
/// command with two makes twice as many at each step, and a few steps of those
/// are more than any host can perform.
pub const MAX_COMMANDS: usize = 4_096;

/// What a command Dialog answers asks for: a node, to be told whether it is
/// held or to have it brought here.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Ask {
    pub(crate) node: Entity,
    pub(crate) fetching: bool,
}

impl Ask {
    /// Why it is not performed where its answer is known.
    pub(crate) fn known(&self) -> String {
        let (node, asked) = match self.fetching {
            true => (&self.node, "fetched"),
            false => (&self.node, "probed"),
        };
        format!("not performed again: this chain of effects has {asked} {node} already")
    }
}

/// How a chain takes a command Dialog answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Standing {
    /// Its answer may be another than any the chain was given.
    Open,
    /// Its answer is known. It is not performed, and its command is told so.
    Known,
    /// Its answer is known, and a command that asked for it was told so in an
    /// earlier step. This one is told nothing a rule reads, since a rule that
    /// asks again for what it is told would never end.
    Told,
}

/// The memory of one chain, handed from each step to the next.
#[derive(Debug, Clone, Default)]
pub(crate) struct Chain {
    /// The asks whose answer is known.
    known: BTreeSet<Ask>,
    /// The known asks a command was told of.
    told: BTreeSet<Ask>,
    /// The steps run since a provider of the host's claimed a command.
    steps: u32,
    /// Whether a step ran: the commands of the first are the host's own.
    begun: bool,
    /// The commands counted against [`MAX_COMMANDS`].
    commands: usize,
    /// The commands the last step had Dialog's own providers answer.
    answered: BTreeSet<Entity>,
}

/// What one step of a chain did.
#[derive(Debug, Default)]
pub(crate) struct Step {
    /// What was asked of Dialog's own providers and performed.
    pub(crate) performed: Vec<Ask>,
    /// What a command was told is known already.
    pub(crate) told: Vec<Ask>,
    /// The commands Dialog's own providers answered.
    pub(crate) answered: Vec<Entity>,
    /// Whether a provider of the host's claimed a command.
    pub(crate) hosted: bool,
    /// The commands it counts ([`Chain::counted`]).
    pub(crate) counted: usize,
}

/// Who a command is for, as a chain counts it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Claim {
    /// A provider of the host's claims it.
    Host,
    /// Dialog's own provider does, for this.
    Asks(Ask),
    /// Nobody does. Whether its rows are all of an answer of Dialog's.
    Nobody { answer: bool },
}

impl Chain {
    /// How `ask` stands by the steps before this one.
    pub(crate) fn standing(&self, ask: &Ask) -> Standing {
        match (self.known.contains(ask), self.told.contains(ask)) {
            (false, _) => Standing::Open,
            (true, false) => Standing::Known,
            (true, true) => Standing::Told,
        }
    }

    /// How many of the commands of the next step, each with who it is for,
    /// count against [`MAX_COMMANDS`]. Not counted are the ones of the first
    /// step, which the host invoked; the ones the host claims; the first to
    /// ask for a node the chain has not asked for, since rules make no nodes;
    /// and the rows the last step answered a command with, where nothing
    /// was added to them.
    pub(crate) fn counted<'c>(&self, claims: impl Iterator<Item = (&'c Entity, Claim)>) -> usize {
        if !self.begun {
            return 0;
        }
        let mut asked = BTreeSet::new();
        claims
            .filter(|(entity, claim)| match claim {
                Claim::Host => false,
                Claim::Asks(ask) => {
                    let opens = ask.node.node_hash().is_some()
                        && self.standing(ask) == Standing::Open
                        && asked.insert(ask.clone());
                    !opens
                }
                Claim::Nobody { answer } => !(*answer && self.answered.contains(*entity)),
            })
            .count()
    }

    /// Why a step that counts `counted` commands may not run, if it may not.
    pub(crate) fn spent(&self, counted: usize) -> Option<String> {
        if self.steps >= MAX_STEPS {
            Some(format!(
                "its chain of effects ran {MAX_STEPS} steps that no provider of the host's took \
                 part in"
            ))
        } else if self.commands + counted > MAX_COMMANDS {
            Some(format!(
                "rules invoked more than {MAX_COMMANDS} commands in its chain of effects that no \
                 provider of the host's claims"
            ))
        } else {
            None
        }
    }

    /// The chain after `step`.
    pub(crate) fn after(mut self, step: Step) -> Self {
        let Step {
            performed,
            told,
            answered,
            hosted,
            counted,
        } = step;
        self.begun = true;
        self.commands += counted;
        self.answered = answered.into_iter().collect();
        self.told.extend(told);
        let fetched: Vec<Ask> = performed
            .iter()
            .filter(|ask| ask.fetching)
            .cloned()
            .collect();
        self.known.extend(performed);
        // A probe of a node fetched since may say another thing, also where
        // both were asked in one step.
        for fetch in fetched {
            let probe = Ask {
                fetching: false,
                ..fetch
            };
            self.known.remove(&probe);
            self.told.remove(&probe);
        }
        self.steps = match hosted {
            true => 0,
            false => self.steps + 1,
        };
        self
    }
}
