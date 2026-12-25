//! What a variable of `... PATTERN` may be used for.
//!
//! A part written `... PATTERN`, in a set, a list or a tuple, takes
//! every member that fits, and each variable of `PATTERN` is collected:
//! it holds what it took of each member, the variables of one part
//! side by side. What a rule may do with it is write it back under
//! `...` in what it concludes, `#{... ?a}` or `[... (?x ?op)]`, once
//! for each member. Nothing else reads it:
//!
//! - another premise, or another place of the pattern, would read the
//!   collection as a value, and of a set that value has an order no
//!   set has;
//! - written bare in a conclusion it would be that value;
//! - collected from a set it is not written under `...` in a list, a
//!   tuple or the parts of a call, which would give the members an
//!   order;
//! - two variables collected by two parts are not written under one
//!   `...`: they took of different members, and do not line up.
//!
//! A part inside a part collects of each member in turn: `?x` of
//! `[... #{... (a ?x)}]` holds, for each item of the list, what each
//! member of the item's set gave. It is written back under as many
//! `...`, and which of them may stand in a list is asked of each.
//!
//! `... ?rest`, a variable alone, is no such variable: it holds what
//! the part took as one value, a set in a set and a list in a list. A
//! rule about syntax may write a set's `... ?rest` in a list or in the
//! parts of a call, where its members stand in the order a stored set
//! keeps them in, the same on every replica. A rule over data may not:
//! the engine builds a list of a list. In neither does it line up with
//! what a part collected.
//!
//! Each is refused where the rule is defined ([`check`]), for a rule
//! about syntax and for a rule over data alike. What a set's part
//! collected is refused again by the engine, for a rule that was never
//! written in this notation (`dialog_query::CollectedError`).

use std::collections::BTreeMap;

use thiserror::Error;

use super::{dots, rest_of};
use crate::syntax::Syntax;

/// Why a rule's use of a variable of `... PATTERN` is refused.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum CollectedError {
    /// The variable stands in a premise outside the part that collects
    /// it.
    #[error(
        "`?{name}` is collected by `{part}`, what it took of each member, and `{premise}` \
         names it as well: a variable of `... PATTERN` is written only under `...` in what \
         the rule concludes. To read each member in a premise, take them as one value with \
         `... ?rest` and write `(?rest collection/member ?member)`"
    )]
    Premise {
        /// The variable.
        name: Box<str>,
        /// The part that collects it, as written.
        part: Box<str>,
        /// The premise that names it outside that part.
        premise: Box<str>,
    },
    /// The variable stands in a conclusion with no `...` before it.
    #[error(
        "`?{name}` is collected by `{part}`, what it took of each member, and `{conclusion}` \
         writes it with no `...` before it: write it under `...`, `#{{... ?{name}}}`, to \
         have each; to have what the part took as one value, write the part `... ?rest`"
    )]
    Bare {
        /// The variable.
        name: Box<str>,
        /// The part that collects it, as written.
        part: Box<str>,
        /// The conclusion that writes it.
        conclusion: Box<str>,
    },
    /// The variable was collected from a set and is written under `...`
    /// where the members have an order.
    #[error(
        "`?{name}` is collected by `{part}` from a set, and `{spread}` writes it in order: a \
         set has no order to give. Write it under `...` in a set, `#{{{spread}}}`"
    )]
    Ordered {
        /// The variable.
        name: Box<str>,
        /// The part that collects it, as written.
        part: Box<str>,
        /// The `... TEMPLATE` that writes it.
        spread: Box<str>,
    },
    /// A rule over data writes a variable that alone took the rest of a
    /// set inside a template under `...`.
    #[error(
        "`?{name}` holds what `{part}` took of a set, one set, and `{spread}` writes it inside \
         a template under `...`, which a rule over data builds once for each item of a list: \
         write it alone, `#{{... ?{name}}}`"
    )]
    Whole {
        /// The variable.
        name: Box<str>,
        /// The part that takes it, as written.
        part: Box<str>,
        /// The `... TEMPLATE` that writes it.
        spread: Box<str>,
    },
    /// Two variables collected by two parts are written under one
    /// `...`.
    #[error(
        "`{spread}` writes `?{name}`, collected by `{part}`, beside `?{other}`, collected by \
         `{other_part}`: the two parts took of different members, so the two do not line \
         up. Write each under a `...` of its own"
    )]
    TwoParts {
        /// One variable.
        name: Box<str>,
        /// The part that collects it.
        part: Box<str>,
        /// The other variable.
        other: Box<str>,
        /// The part that collects that one.
        other_part: Box<str>,
        /// The `... TEMPLATE` that writes both.
        spread: Box<str>,
    },
}

/// One `... PATTERN` a variable stands inside.
#[derive(Clone, Debug)]
struct Level {
    /// Which of the rule it is.
    at: usize,
    /// Whether it takes of a set.
    unordered: bool,
    /// The part as written.
    written: String,
}

/// Where a variable is collected: every `... PATTERN` around it, the
/// outermost first.
#[derive(Clone, Debug)]
struct Site(Vec<Level>);

impl Site {
    /// The parts, told from any other place's.
    fn at(&self) -> impl Iterator<Item = usize> + '_ {
        self.0.iter().map(|level| level.at)
    }

    /// The outermost part, as written.
    fn part(&self) -> Box<str> {
        self.0
            .first()
            .map_or("...", |level| level.written.as_str())
            .into()
    }
}

/// Which rule a [`check`] is of.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Over {
    /// A rule about syntax, whose templates the notation fills.
    Syntax,
    /// A rule over data, which the engine evaluates.
    Data,
}

/// What the premises say of variables.
#[derive(Default)]
struct Named {
    /// Those a part collects, and where.
    collected: Vec<(String, Site)>,
    /// Those named anywhere else.
    plain: Vec<String>,
    /// Those that alone took the rest of a set, with the part.
    rests: Vec<(String, Level)>,
}

/// The walk over the premises of a rule.
#[derive(Default)]
struct Premises {
    /// How many parts it has come by.
    parts: usize,
    /// The parts it stands inside.
    within: Vec<Level>,
}

fn is_set(node: &Syntax) -> bool {
    crate::select::is_set(node) || crate::select::is_empty_set(node)
}

impl Premises {
    fn level(&mut self, node: &Syntax, unordered: bool) -> Level {
        self.parts += 1;
        Level {
            at: self.parts,
            unordered,
            written: node.to_string(),
        }
    }

    fn read(&mut self, node: &Syntax, unordered: bool, named: &mut Named) {
        if let Some(repeated) = rest_of(node) {
            match repeated {
                Syntax::Variable(name) => {
                    if unordered && self.within.is_empty() {
                        let level = self.level(node, true);
                        named.rests.push((name.clone(), level));
                    }
                    self.read(repeated, false, named);
                }
                Syntax::Blank => {}
                pattern => {
                    let level = self.level(node, unordered);
                    self.within.push(level);
                    self.read(pattern, false, named);
                    self.within.pop();
                }
            }
            return;
        }
        match node {
            Syntax::Variable(name) if self.within.is_empty() => named.plain.push(name.clone()),
            Syntax::Variable(name) => named
                .collected
                .push((name.clone(), Site(self.within.clone()))),
            Syntax::Blank | Syntax::Constant(_) | Syntax::Reference(_) => {}
            Syntax::Tuple(items) => items.iter().for_each(|item| self.read(item, false, named)),
            Syntax::Map(entries) if is_set(node) => entries
                .iter()
                .for_each(|(_, member)| self.read(member, true, named)),
            Syntax::Map(entries) => entries.iter().for_each(|(key, value)| {
                self.read(key, false, named);
                self.read(value, false, named);
            }),
            Syntax::Application(operator, operand) => {
                self.read(operator, false, named);
                operand
                    .items
                    .iter()
                    .chain(operand.terms.values())
                    .for_each(|item| self.read(item, false, named));
            }
        }
    }
}

/// One `... TEMPLATE` of a conclusion, being walked.
struct Spread {
    /// Whether what it writes has an order.
    ordered: bool,
    /// It, as written.
    written: String,
    /// Whether it writes a variable alone.
    alone: bool,
    /// The first variable under it a part took, the part and how it is
    /// written.
    first: Option<(String, usize, Box<str>)>,
}

/// The walk over a conclusion of a rule.
struct Conclusion<'a> {
    over: Over,
    collected: &'a BTreeMap<String, Site>,
    rests: &'a BTreeMap<String, Level>,
    whole: &'a Syntax,
    within: Vec<Spread>,
}

impl Conclusion<'_> {
    /// Note that the variable `name`, of the part `at`, is written under
    /// the spread at `depth`: refused beside one of another part.
    fn beside(
        &mut self,
        depth: usize,
        name: &str,
        at: usize,
        part: Box<str>,
    ) -> Result<(), CollectedError> {
        let spread = &mut self.within[depth];
        match &spread.first {
            Some((other, other_at, other_part)) if *other_at != at => {
                Err(CollectedError::TwoParts {
                    name: other.as_str().into(),
                    part: other_part.clone(),
                    other: name.into(),
                    other_part: part,
                    spread: spread.written.as_str().into(),
                })
            }
            Some(_) => Ok(()),
            None => {
                spread.first = Some((name.to_string(), at, part));
                Ok(())
            }
        }
    }

    fn variable(&mut self, name: &str) -> Result<(), CollectedError> {
        if let Some(rest) = self.rests.get(name) {
            let Some(spread) = self.within.first() else {
                return Ok(());
            };
            if spread.ordered && self.over == Over::Data {
                return Err(CollectedError::Ordered {
                    name: name.into(),
                    part: rest.written.as_str().into(),
                    spread: spread.written.as_str().into(),
                });
            }
            if self.over == Over::Data && !(spread.alone && self.within.len() == 1) {
                return Err(CollectedError::Whole {
                    name: name.into(),
                    part: rest.written.as_str().into(),
                    spread: spread.written.as_str().into(),
                });
            }
            let (at, part) = (rest.at, rest.written.as_str().into());
            return self.beside(0, name, at, part);
        }
        let Some(site) = self.collected.get(name) else {
            return Ok(());
        };
        for (depth, level) in site.0.iter().enumerate() {
            let Some(spread) = self.within.get(depth) else {
                return Err(CollectedError::Bare {
                    name: name.into(),
                    part: site.part(),
                    conclusion: self.whole.to_string().into(),
                });
            };
            if spread.ordered && level.unordered {
                return Err(CollectedError::Ordered {
                    name: name.into(),
                    part: level.written.as_str().into(),
                    spread: spread.written.as_str().into(),
                });
            }
            self.beside(depth, name, level.at, level.written.as_str().into())?;
        }
        Ok(())
    }

    fn spread(
        &mut self,
        template: &Syntax,
        ordered: bool,
        written: &Syntax,
    ) -> Result<(), CollectedError> {
        self.within.push(Spread {
            ordered,
            written: written.to_string(),
            alone: matches!(template, Syntax::Variable(_)),
            first: None,
        });
        let checked = self.read(template, true);
        self.within.pop();
        checked
    }

    fn read(&mut self, node: &Syntax, ordered: bool) -> Result<(), CollectedError> {
        if let Some(template) = rest_of(node) {
            return self.spread(template, ordered, node);
        }
        match node {
            Syntax::Variable(name) => self.variable(name),
            Syntax::Blank | Syntax::Constant(_) | Syntax::Reference(_) => Ok(()),
            Syntax::Tuple(items) => items.iter().try_for_each(|item| self.read(item, true)),
            Syntax::Map(entries) if is_set(node) => entries
                .iter()
                .try_for_each(|(_, member)| self.read(member, false)),
            Syntax::Map(entries) => entries.iter().try_for_each(|(key, value)| {
                // The entries a map spreads have no order.
                if dots(key) {
                    return self.spread(value, false, node);
                }
                self.read(key, false)?;
                self.read(value, false)
            }),
            Syntax::Application(operator, operand) => {
                self.read(operator, true)?;
                operand
                    .items
                    .iter()
                    .chain(operand.terms.values())
                    .try_for_each(|item| self.read(item, true))
            }
        }
    }
}

/// Refuse a rule that uses a variable of `... PATTERN` for anything but
/// writing it back under `...` in what it concludes: `premises` are
/// what must hold and what must not, `conclusions` what the rule
/// asserts, retracts or concludes. See the [module](self).
pub(crate) fn check<'a>(
    over: Over,
    premises: impl Iterator<Item = &'a Syntax>,
    conclusions: impl Iterator<Item = &'a Syntax>,
) -> Result<(), CollectedError> {
    let mut walk = Premises::default();
    let read: Vec<(&Syntax, Named)> = premises
        .map(|form| {
            let mut named = Named::default();
            walk.read(form, false, &mut named);
            (form, named)
        })
        .collect();
    if walk.parts == 0 {
        return Ok(());
    }
    let mut collected: BTreeMap<String, Site> = BTreeMap::new();
    let mut rests: BTreeMap<String, Level> = BTreeMap::new();
    for (_, named) in &read {
        rests.extend(named.rests.iter().cloned());
        for (name, site) in &named.collected {
            // Named anywhere else among the premises, in a part that
            // collects or out of one.
            for (form, other) in &read {
                let elsewhere = other.plain.contains(name)
                    || other
                        .collected
                        .iter()
                        .any(|(again, place)| again == name && !place.at().eq(site.at()));
                if elsewhere {
                    return Err(CollectedError::Premise {
                        name: name.as_str().into(),
                        part: site.part(),
                        premise: form.to_string().into(),
                    });
                }
            }
            collected.insert(name.clone(), site.clone());
        }
    }
    conclusions.into_iter().try_for_each(|whole| {
        Conclusion {
            over,
            collected: &collected,
            rests: &rests,
            whole,
            within: Vec::new(),
        }
        .read(whole, true)
    })
}
