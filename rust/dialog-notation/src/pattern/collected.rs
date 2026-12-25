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
//! `... ?rest`, a variable alone, is no such variable: it holds what
//! the part took as one value, a set in a set and a list in a list.
//!
//! Each is refused where the rule is defined ([`check`]), for a rule
//! about syntax and for a rule over data alike.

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

/// A part that collects: where it stands among the premises, and
/// whether it takes of a set.
#[derive(Clone, Debug)]
struct Site {
    /// Which `... PATTERN` of the rule it is.
    at: usize,
    /// Whether the part is a set's.
    unordered: bool,
    /// The part as written.
    written: String,
}

/// What one premise says of variables: those a part of it collects,
/// and those it names anywhere else.
#[derive(Default)]
struct Named {
    collected: Vec<(String, Site)>,
    plain: Vec<String>,
}

fn is_set(node: &Syntax) -> bool {
    crate::select::is_set(node) || crate::select::is_empty_set(node)
}

fn premise(node: &Syntax, unordered: bool, sites: &mut usize, named: &mut Named) {
    if let Some(repeated) = rest_of(node) {
        match repeated {
            Syntax::Variable(name) => named.plain.push(name.clone()),
            Syntax::Blank => {}
            pattern => {
                *sites += 1;
                let site = Site {
                    at: *sites,
                    unordered,
                    written: node.to_string(),
                };
                let mut names = Vec::new();
                pattern.variables(&mut names);
                names.sort();
                names.dedup();
                named
                    .collected
                    .extend(names.into_iter().map(|name| (name, site.clone())));
            }
        }
        return;
    }
    match node {
        Syntax::Variable(name) => named.plain.push(name.clone()),
        Syntax::Blank | Syntax::Constant(_) | Syntax::Reference(_) => {}
        Syntax::Tuple(items) => items
            .iter()
            .for_each(|item| premise(item, false, sites, named)),
        Syntax::Map(entries) if is_set(node) => entries
            .iter()
            .for_each(|(_, member)| premise(member, true, sites, named)),
        Syntax::Map(entries) => entries.iter().for_each(|(key, value)| {
            premise(key, false, sites, named);
            premise(value, false, sites, named);
        }),
        Syntax::Application(operator, operand) => {
            premise(operator, false, sites, named);
            operand
                .items
                .iter()
                .chain(operand.terms.values())
                .for_each(|item| premise(item, false, sites, named));
        }
    }
}

fn conclusion(
    node: &Syntax,
    ordered: bool,
    collected: &BTreeMap<String, Site>,
    whole: &Syntax,
) -> Result<(), CollectedError> {
    let spread = |template: &Syntax, ordered: bool, written: &Syntax| {
        let mut names = Vec::new();
        template.variables(&mut names);
        let mut first: Option<(&String, &Site)> = None;
        for name in &names {
            let Some(site) = collected.get(name) else {
                continue;
            };
            if ordered && site.unordered {
                return Err(CollectedError::Ordered {
                    name: name.as_str().into(),
                    part: site.written.as_str().into(),
                    spread: written.to_string().into(),
                });
            }
            match first {
                Some((other, other_site)) if other_site.at != site.at => {
                    return Err(CollectedError::TwoParts {
                        name: other.as_str().into(),
                        part: other_site.written.as_str().into(),
                        other: name.as_str().into(),
                        other_part: site.written.as_str().into(),
                        spread: written.to_string().into(),
                    });
                }
                Some(_) => {}
                None => first = Some((name, site)),
            }
        }
        Ok(())
    };
    if let Some(template) = rest_of(node) {
        return spread(template, ordered, node);
    }
    match node {
        Syntax::Variable(name) => match collected.get(name) {
            Some(site) => Err(CollectedError::Bare {
                name: name.as_str().into(),
                part: site.written.as_str().into(),
                conclusion: whole.to_string().into(),
            }),
            None => Ok(()),
        },
        Syntax::Blank | Syntax::Constant(_) | Syntax::Reference(_) => Ok(()),
        Syntax::Tuple(items) => items
            .iter()
            .try_for_each(|item| conclusion(item, true, collected, whole)),
        Syntax::Map(entries) if is_set(node) => entries
            .iter()
            .try_for_each(|(_, member)| conclusion(member, false, collected, whole)),
        Syntax::Map(entries) => entries.iter().try_for_each(|(key, value)| {
            // The entries a map spreads have no order.
            if dots(key) {
                return spread(value, false, node);
            }
            conclusion(key, false, collected, whole)?;
            conclusion(value, false, collected, whole)
        }),
        Syntax::Application(operator, operand) => {
            conclusion(operator, true, collected, whole)?;
            operand
                .items
                .iter()
                .chain(operand.terms.values())
                .try_for_each(|item| conclusion(item, true, collected, whole))
        }
    }
}

/// Refuse a rule that uses a variable of `... PATTERN` for anything but
/// writing it back under `...` in what it concludes: `premises` are
/// what must hold and what must not, `conclusions` what the rule
/// asserts, retracts or concludes. See the [module](self).
pub(crate) fn check<'a>(
    premises: impl Iterator<Item = &'a Syntax>,
    conclusions: impl Iterator<Item = &'a Syntax>,
) -> Result<(), CollectedError> {
    let mut sites = 0;
    let read: Vec<(&Syntax, Named)> = premises
        .map(|form| {
            let mut named = Named::default();
            premise(form, false, &mut sites, &mut named);
            (form, named)
        })
        .collect();
    if sites == 0 {
        return Ok(());
    }
    let mut collected: BTreeMap<String, Site> = BTreeMap::new();
    for (_, named) in &read {
        for (name, site) in &named.collected {
            // Named anywhere else among the premises, in a part that
            // collects or out of one.
            for (form, other) in &read {
                let elsewhere = other.plain.contains(name)
                    || other
                        .collected
                        .iter()
                        .any(|(again, at)| again == name && at.at != site.at);
                if elsewhere {
                    return Err(CollectedError::Premise {
                        name: name.as_str().into(),
                        part: site.written.as_str().into(),
                        premise: form.to_string().into(),
                    });
                }
            }
            collected.insert(name.clone(), site.clone());
        }
    }
    conclusions.into_iter().try_for_each(|form| conclusion(form, true, &collected, form))
}
