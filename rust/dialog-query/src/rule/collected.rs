//! What a rule may do with what a set's part collected.
//!
//! A run of a set pattern that is a pattern, `#{... ["assert" ?a]}`,
//! takes every member that fits, and each variable of it holds a list,
//! one item for each member. A set has no order, so that list says
//! something no set does: which member comes first. A rule may write
//! the variable back under a run of a set in what it concludes,
//! `#{... ?a}`, where the order is lost again, and may read it nowhere
//! else:
//!
//! - in another premise, or in another place of one;
//! - in a conclusion outside a run, which would be the list;
//! - under a run of a list, which would give the members an order;
//! - under one run beside a variable another part took, whose items are
//!   of other members.
//!
//! Such a run names no variable of a map's member that may be absent
//! either: a member of the set without it would give nothing, and the
//! lists would not line up.
//!
//! This is checked of every rule its writer compiles, whether through
//! this crate, from a notation, or from a body a peer stored
//! ([`TypeError::Collected`](crate::error::TypeError::Collected)). A rule
//! that is stored and fails it is set aside as one that does not compile
//! is.
//!
//! What a list's run collected has the list's own order, the same on
//! every replica, and is let be. A run that is a variable alone holds one
//! value, the set of what it took. The engine builds a list of a list, so
//! that set is refused under a run of a list, where the rule would
//! conclude nothing.

use std::collections::BTreeMap;

use thiserror::Error;

use crate::pattern::Pattern;
use crate::premise::Premise;
use crate::reduce::ReduceSpec;
use crate::rule::write::Writes;
use crate::term::Term;
use crate::types::Any;

/// Why a rule's use of a variable a part of a set pattern took is
/// refused. See the [module](self).
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum CollectedError {
    /// The variable is read by a premise outside the part that takes it.
    #[error(
        "?{name} is taken of each member of a set by a run of a set pattern, and {premise} \
         reads it as well: it may be written only under a run of a set in what the rule \
         concludes. To read each member in a premise, take them under a run that is one \
         variable and read `collection-member` of it"
    )]
    Premise {
        /// The variable.
        name: Box<str>,
        /// The premise that reads it, as displayed.
        premise: Box<str>,
    },
    /// The variable is concluded outside a run.
    #[error(
        "?{name} is taken of each member of a set by a run of a set pattern, and {relation} \
         concludes it outside a run: a set has no order, so the list of what was taken is no \
         value. Conclude it under a run of a set"
    )]
    Bare {
        /// The variable.
        name: Box<str>,
        /// The relation concluded.
        relation: Box<str>,
    },
    /// The variable is concluded under a run of a list.
    #[error(
        "?{name} is taken of a set, and {relation} concludes it under a run of a list: a set \
         has no order to give. Conclude it under a run of a set"
    )]
    Ordered {
        /// The variable.
        name: Box<str>,
        /// The relation concluded.
        relation: Box<str>,
    },
    /// A variable that alone took what a set pattern's parts left, one
    /// set, is concluded inside a pattern under a run.
    #[error(
        "?{name} holds the members a run of a set pattern took as one set, and {relation} \
         concludes it inside a pattern under a run, which is built once for each item of a \
         list: conclude it alone under a run of a set"
    )]
    Whole {
        /// The variable.
        name: Box<str>,
        /// The relation concluded.
        relation: Box<str>,
    },
    /// The variable is concluded under one run beside another that was
    /// not taken with it.
    #[error(
        "{relation} concludes ?{name} and ?{other} under one run, and two parts took them of \
         different members, so they do not line up. Conclude each under a run of its own"
    )]
    TwoParts {
        /// One variable.
        name: Box<str>,
        /// The other.
        other: Box<str>,
        /// The relation concluded.
        relation: Box<str>,
    },
    /// A run of a set names a variable of a map's member that may be
    /// absent.
    #[error(
        "{premise} takes ?{name} of each member of a set by a run of a set pattern, and the \
         member may be absent: one without it gives nothing, and what the others give would \
         not line up. Leave the variable unnamed, or take the members that have it by a run \
         of their own"
    )]
    Unaligned {
        /// The variable.
        name: Box<str>,
        /// The premise that takes it, as displayed.
        premise: Box<str>,
    },
}

/// The runs a variable stands inside, the outermost first: which of the
/// rule each is, and whether it takes of a set.
type Site = Vec<(usize, bool)>;

/// What the premises say of variables: where each is named, and those
/// that alone took what a set pattern's parts left.
#[derive(Default)]
struct Read {
    runs: usize,
    within: Site,
    named: Vec<(String, Site)>,
    rests: Vec<String>,
    /// The first variable of a run of a set that may be absent.
    unaligned: Option<String>,
}

impl Read {
    fn term(&mut self, term: &Term<Any>) {
        if let Some(name) = term.name() {
            self.named.push((name.to_string(), self.within.clone()));
        }
    }

    fn run(&mut self, each: &Pattern, unordered: bool) {
        self.runs += 1;
        self.within.push((self.runs, unordered));
        self.pattern(each);
        self.within.pop();
    }

    fn pattern(&mut self, pattern: &Pattern) {
        match pattern {
            Pattern::Term(term) => self.term(term),
            Pattern::Map(map) => {
                let of_a_set = self.within.iter().any(|(_, unordered)| *unordered);
                for (_, part) in map.entries() {
                    if let Pattern::Term(term) = part
                        && of_a_set
                        && term.is_optional()
                        && self.unaligned.is_none()
                    {
                        self.unaligned = term.name().map(str::to_string);
                    }
                    self.pattern(part);
                }
                map.rest().into_iter().for_each(|rest| self.term(rest));
            }
            Pattern::List(list) => {
                list.items().iter().for_each(|item| self.pattern(item));
                match list.each() {
                    Some(each) => self.run(each, false),
                    None => list.run().into_iter().for_each(|run| self.term(run)),
                }
                list.after().iter().for_each(|item| self.pattern(item));
            }
            Pattern::Set(set) => {
                set.ones().for_each(|one| self.pattern(one));
                for run in set.runs() {
                    match run {
                        Pattern::Term(term) => {
                            if !set.is_built() && self.within.is_empty() {
                                self.rests.extend(term.name().map(str::to_string));
                            }
                            self.term(term);
                        }
                        // The set of what its parts are takes nothing
                        // apart: a variable of it is read.
                        each if set.is_built() => self.pattern(each),
                        each => self.run(each, true),
                    }
                }
            }
        }
    }
}

/// The walk over one write of a head.
struct Write<'a> {
    collected: &'a BTreeMap<String, Site>,
    /// The variables that alone took the rest of a set.
    rests: &'a [String],
    relation: String,
    /// The runs it stands under: whether each is of a list, and the
    /// first variable under it, with the run that took it.
    within: Vec<(bool, Option<(String, usize)>)>,
}

impl Write<'_> {
    fn term(&mut self, term: &Term<Any>) -> Result<(), CollectedError> {
        let Some(name) = term.name() else {
            return Ok(());
        };
        let Some(site) = self.collected.get(name) else {
            // A variable alone under a run is no term of a pattern
            // under it ([`Self::run`]).
            return match self.within.is_empty() || !self.rest(name) {
                true => Ok(()),
                false => Err(CollectedError::Whole {
                    name: name.into(),
                    relation: self.relation.as_str().into(),
                }),
            };
        };
        let last = site.iter().rposition(|(_, unordered)| *unordered);
        for (depth, (at, unordered)) in site.iter().enumerate() {
            let Some((ordered, first)) = self.within.get_mut(depth) else {
                // What is left is the lists of a list's own order.
                if last.is_none_or(|last| last < depth) {
                    return Ok(());
                }
                return Err(CollectedError::Bare {
                    name: name.into(),
                    relation: self.relation.as_str().into(),
                });
            };
            if *ordered && *unordered {
                return Err(CollectedError::Ordered {
                    name: name.into(),
                    relation: self.relation.as_str().into(),
                });
            }
            match first {
                Some((other, by)) if by != at => {
                    return Err(CollectedError::TwoParts {
                        name: other.as_str().into(),
                        other: name.into(),
                        relation: self.relation.as_str().into(),
                    });
                }
                Some(_) => {}
                None => *first = Some((name.to_string(), *at)),
            }
        }
        Ok(())
    }

    fn rest(&self, name: &str) -> bool {
        self.rests.iter().any(|rest| rest == name)
    }

    fn run(&mut self, each: &Pattern, ordered: bool) -> Result<(), CollectedError> {
        if self.within.is_empty()
            && let Some(name) = each.name().filter(|name| self.rest(name))
        {
            return match ordered {
                false => Ok(()),
                true => Err(CollectedError::Ordered {
                    name: name.into(),
                    relation: self.relation.as_str().into(),
                }),
            };
        }
        self.within.push((ordered, None));
        let checked = self.pattern(each);
        self.within.pop();
        checked
    }

    fn pattern(&mut self, pattern: &Pattern) -> Result<(), CollectedError> {
        match pattern {
            Pattern::Term(term) => self.term(term),
            Pattern::Map(map) => {
                map.entries()
                    .iter()
                    .try_for_each(|(_, part)| self.pattern(part))?;
                map.rest().into_iter().try_for_each(|rest| self.term(rest))
            }
            Pattern::List(list) => {
                list.items()
                    .iter()
                    .try_for_each(|item| self.pattern(item))?;
                match (list.each(), list.run()) {
                    (Some(each), _) => self.run(each, true)?,
                    (None, Some(run)) => self.run(&Pattern::Term(run.clone()), true)?,
                    (None, None) => {}
                }
                list.after().iter().try_for_each(|item| self.pattern(item))
            }
            Pattern::Set(set) => {
                set.ones().try_for_each(|one| self.pattern(one))?;
                set.runs().try_for_each(|run| self.run(run, false))
            }
        }
    }
}

/// Refuse a rule that reads what a set's part collected anywhere but
/// under a run of a set in what it concludes. `writes` are its head's,
/// and `reduce` its folds.
pub(crate) fn check(
    premises: &[Premise],
    writes: Option<&Writes>,
    reduce: &[(String, ReduceSpec)],
) -> Result<(), CollectedError> {
    // A rule with no pattern collects nothing.
    if !premises
        .iter()
        .any(|premise| premise.parameters().has_shapes())
    {
        return Ok(());
    }
    let mut read = Read::default();
    let mut ends = Vec::with_capacity(premises.len());
    for premise in premises {
        let parameters = premise.parameters();
        for (place, term) in parameters.iter() {
            if parameters.shape(place).is_none() {
                read.term(term);
            }
        }
        for (_, pattern) in parameters.shapes() {
            read.pattern(pattern);
        }
        if let Some(name) = read.unaligned {
            return Err(CollectedError::Unaligned {
                name: name.into(),
                premise: premise.to_string().into(),
            });
        }
        ends.push(read.named.len());
    }
    let of_a_set = |site: &Site| site.iter().any(|(_, unordered)| *unordered);
    let mut collected: BTreeMap<String, Site> = BTreeMap::new();
    for (name, site) in read.named.iter().filter(|(_, site)| of_a_set(site)) {
        if let Some(at) = read
            .named
            .iter()
            .position(|(other, place)| other == name && place != site)
        {
            let premise = ends.partition_point(|end| *end <= at);
            return Err(CollectedError::Premise {
                name: name.as_str().into(),
                premise: premises[premise].to_string().into(),
            });
        }
        collected.insert(name.clone(), site.clone());
    }
    let rests = read.rests;
    if collected.is_empty() && rests.is_empty() {
        return Ok(());
    }
    // What a list's part took lines up with nothing a set's did.
    for (name, site) in &read.named {
        if !site.is_empty() {
            collected
                .entry(name.clone())
                .or_insert_with(|| site.clone());
        }
    }
    for (_, write) in writes.into_iter().flat_map(Writes::iter) {
        let mut walk = Write {
            collected: &collected,
            rests: &rests,
            relation: write.the().to_string(),
            within: Vec::new(),
        };
        walk.term(&write.of)?;
        write.key.iter().try_for_each(|key| walk.term(key))?;
        write
            .fold
            .iter()
            .filter_map(|fold| fold.by.as_ref())
            .try_for_each(|by| walk.term(by))?;
        walk.pattern(&write.is)?;
    }
    for (field, spec) in reduce {
        let mut walk = Write {
            collected: &collected,
            rests: &rests,
            relation: field.clone(),
            within: Vec::new(),
        };
        walk.term(&spec.of)?;
        spec.with.iter().try_for_each(|with| walk.term(with))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
