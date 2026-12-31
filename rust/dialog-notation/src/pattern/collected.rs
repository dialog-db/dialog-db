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
//! A key a member may leave out, `(option PATTERN)`, holds no named
//! variable inside a part: the members that leave it out would give
//! nothing, and what the others gave would line up with the wrong ones.
//! A blank there says only that the key may be there.
//!
//! In a rule about syntax the last part of a call or of a list may be left out
//! as a key may, `(app/log ?p (option ?note))`, and a variable under
//! `(option …)` outside any part holds one form or nothing. What the rule concludes writes it only by the
//! same mark, as the value of a key it asserts, `:app/nick (option ?nick)`,
//! and the key is left out where there is nothing ([`optional`]). A variable
//! that something that must hold names as well is always something, and is
//! written as any other. A rule over data is refused a variable that may be
//! nothing where it is compiled.
//!
//! Each is refused where the rule is defined ([`check`]), for a rule
//! about syntax and for a rule over data alike. What a set's part
//! collected is refused again by the engine, for a rule that was never
//! written in this notation (`dialog_query::CollectedError`).

use std::collections::{BTreeMap, BTreeSet};

use thiserror::Error;

use super::optional::Place;
use super::{dots, optional, optional_last, rest_of};
use crate::primitive::QUASIQUOTE;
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
         `... ?rest` and write `(?rest collection-member ?member)`"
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
    /// A part names a variable under a key its members may leave out.
    #[error(
        "`{part}` takes several members, and `?{name}` stands under `(option …)` in it: a \
         member that leaves the key out gives nothing for `?{name}`, and what the others \
         give would not line up. Leave the key out of the pattern, with `...` at the end of \
         the map to let other keys be, or write a part of its own for the members that have \
         it"
    )]
    Unaligned {
        /// The variable.
        name: Box<str>,
        /// The part, as written.
        part: Box<str>,
    },
    /// A part of a pattern over data names a variable its members may have no
    /// value for: the last part of a list, or a key they may leave out.
    #[error(
        "`{part}` takes several members side by side, and `?{name}` stands under `(option …)` in \
         it: a member without one gives nothing for `?{name}`, and what the others give would not \
         line up. Read the members one at a time, `(?all collection-member {each})`, with `?all` \
         for the whole value"
    )]
    MemberMissing {
        /// The variable.
        name: Box<str>,
        /// The part, as written.
        part: Box<str>,
        /// What each member matches, as written.
        each: Box<str>,
    },
    /// A `... PATTERN` of a list or a set says the type of a part of an item,
    /// which is not asked yet.
    #[error(
        "`{part}` says the type `{typed}` of a part of every item, and types in a `... PATTERN` \
         aren't supported yet. Read the items one at a time, `(?all collection-member {each})`, \
         with `?all` for the whole list or set"
    )]
    MemberTyped {
        /// The typed part, as written.
        typed: Box<str>,
        /// The `... PATTERN`, as written.
        part: Box<str>,
        /// What each item matches, as written.
        each: Box<str>,
    },
    /// A rule about syntax asserts, as the value of a key, a variable that
    /// holds nothing where the form leaves its own key out, and does not
    /// say so.
    #[error(
        "`?{name}` is bound by `{option}` alone, and `{conclusion}` writes it as if it were \
         always there: where the form leaves it out there is nothing to write. Write \
         `:{key} (option ?{name})`, which leaves `:{key}` out there"
    )]
    MayBeNothing {
        /// The variable.
        name: Box<str>,
        /// The pattern of the key, as written.
        option: Box<str>,
        /// The conclusion that writes it.
        conclusion: Box<str>,
        /// The key whose value it is written as.
        key: Box<str>,
    },
    /// A rule about syntax writes a variable that may hold nothing where no
    /// key can be left out for it, marked or not.
    #[error(
        "`?{name}` is bound by `{option}` alone, and `{conclusion}` writes it where nothing can \
         be left out: `(option ?{name})` stands only as the value of a key, in what is asserted, \
         as in `(assert (?p :app/name ?label :app/nick (option ?{name})))`, or in the named \
         parts of another form, as in `(app/log ?p {{:nick (option ?{name})}})`. Write the pattern without `(option …)` in a rule of its own, for the forms \
         that have it"
    )]
    NothingLeftOut {
        /// The variable.
        name: Box<str>,
        /// The pattern of the key, as written.
        option: Box<str>,
        /// The conclusion that writes it.
        conclusion: Box<str>,
    },
    /// A pattern of a rule about syntax marks a part that a form cannot leave
    /// out.
    #[error(
        "`{option}` stands in `{within}` where a form can leave nothing out: the value of a key \
         may be missing, `{{:key {option}}}`, and so may the last part of a call or of a list, \
         with no `...` before it. For a form that says `{option}` itself, quote it: `'{option}`"
    )]
    NotLast {
        /// The mark, as written.
        option: Box<str>,
        /// What it stands in, as written.
        within: Box<str>,
    },
    /// Every fact a rule about syntax asserts may be left out, so a form may
    /// come to an assertion of nothing.
    #[error(
        "`{conclusion}` asserts only what `(option …)` may leave out: a form that gives none of \
         it comes to an assertion of nothing. Assert something that is always there beside it, \
         or write the pattern without `(option …)`, for the forms that have it"
    )]
    NothingAsserted {
        /// The conclusion.
        conclusion: Box<str>,
    },
    /// A rule about syntax leaves out a key the claim of its relation says
    /// is always there.
    #[error(
        "`:{key} (option ?{name})` says that `:{key}` may be missing, and `{claim}` says that it \
         always has a value: something that may be missing cannot be passed for something that \
         may not. Declare it `(option {kind})`, or write `:{key} ?{name}`, in a rule for the forms \
         that have it"
    )]
    Required {
        /// The variable.
        name: Box<str>,
        /// The key whose value it is written as.
        key: Box<str>,
        /// The type the claim gives the key.
        kind: Box<str>,
        /// The claim, as written.
        claim: Box<str>,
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
    /// Those under a key that may be left out, with its pattern.
    optional: Vec<(String, String)>,
    /// Those named where something must be there.
    required: Vec<String>,
}

/// The walk over the premises of a rule.
#[derive(Default)]
struct Premises {
    /// How many parts it has come by.
    parts: usize,
    /// The parts it stands inside.
    within: Vec<Level>,
    /// The pattern of the key that may be left out it stands under.
    option: Option<String>,
    /// The first variable found under such a key inside a part.
    unaligned: Option<CollectedError>,
    /// Whether it is of a rule about syntax, where the last part of a call or
    /// of a list in a pattern may be left out as a key may
    /// ([`optional_last`]). Over data the engine reads a list so.
    syntax: bool,
    /// Whether it stands in a pattern, after a backtick.
    pattern: bool,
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
                    // It holds what was taken, none where the key is
                    // left out, and so is always something.
                    let option = self.option.take();
                    self.read(repeated, false, named);
                    self.option = option;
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
            Syntax::Variable(name) if self.within.is_empty() => {
                named.plain.push(name.clone());
                match &self.option {
                    Some(option) => named.optional.push((name.clone(), option.clone())),
                    None => named.required.push(name.clone()),
                }
            }
            Syntax::Variable(name) => named
                .collected
                .push((name.clone(), Site(self.within.clone()))),
            Syntax::Blank | Syntax::Constant(_) | Syntax::Reference(_) => {}
            Syntax::Tuple(items) => self.run(items, named),
            Syntax::Map(entries) if is_set(node) => entries
                .iter()
                .for_each(|(_, member)| self.read(member, true, named)),
            Syntax::Map(entries) => entries.iter().for_each(|(key, value)| {
                self.read(key, false, named);
                self.under_key(value, named);
            }),
            // `'(option x)` in a pattern is that form.
            _ if self.pattern && crate::phase::quoted_option(node).is_some() => {
                if let Some(form) = crate::phase::quoted_option(node) {
                    self.read(form, unordered, named);
                }
            }
            Syntax::Application(operator, operand) => {
                let outer = self.pattern;
                self.pattern |= self.syntax && node.applies() == Some(QUASIQUOTE);
                self.read(operator, false, named);
                self.run(&operand.items, named);
                operand
                    .terms
                    .values()
                    .for_each(|item| self.under_key(item, named));
                self.pattern = outer;
            }
            Syntax::Said(form, said) => {
                self.read(form, unordered, named);
                said.iter()
                    .flat_map(|said| &said.values)
                    .for_each(|value| self.read(value, false, named));
            }
        }
    }

    /// Read the parts of a call or of a list, the last of which a form may
    /// leave out.
    fn run(&mut self, parts: &[Syntax], named: &mut Named) {
        match optional_last(parts).filter(|_| self.pattern) {
            Some((before, _)) => {
                before.iter().for_each(|item| self.read(item, false, named));
                self.under_key(&parts[before.len()], named);
            }
            None => parts.iter().for_each(|item| self.read(item, false, named)),
        }
    }

    /// Read the pattern of a key, which may say that the key may be left
    /// out.
    fn under_key(&mut self, pattern: &Syntax, named: &mut Named) {
        let (may_be_absent, held) = crate::phase::under_key(pattern);
        if !may_be_absent {
            return self.read(held, false, named);
        }
        if let Some(part) = self.within.first() {
            let mut names = Vec::new();
            held.mentioned(&mut names);
            if let Some(name) = names.first()
                && self.unaligned.is_none()
            {
                self.unaligned = Some(CollectedError::Unaligned {
                    name: name.as_str().into(),
                    part: part.written.as_str().into(),
                });
            }
        }
        let outer = self.option.clone();
        self.option.get_or_insert_with(|| pattern.to_string());
        self.read(held, false, named);
        self.option = outer;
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
            Syntax::Said(form, said) => {
                self.read(form, ordered)?;
                said.iter()
                    .flat_map(|said| &said.values)
                    .try_for_each(|value| self.read(value, true))
            }
        }
    }
}

/// Refuse the use the conclusion `whole` makes of a variable that may hold
/// nothing, those of `may`, with the pattern of the key that binds each: it
/// is written by the mark `(option ?name)` alone, as the value of a key in
/// what is asserted or given to a form of an author's.
fn left_out(whole: &Syntax, may: &BTreeMap<String, String>) -> Result<(), CollectedError> {
    fn walk(
        node: &Syntax,
        (whole, may, expands): (&Syntax, &BTreeMap<String, String>, bool),
        place: Place,
    ) -> Result<(), CollectedError> {
        for part in optional::parts(node, place) {
            let key = part.key.filter(|_| expands && part.place != Place::Other);
            if key.is_some()
                && optional::marked(part.node).is_some_and(|name| may.contains_key(name))
            {
                continue;
            }
            let Syntax::Variable(name) = part.node else {
                walk(part.node, (whole, may, expands), part.place)?;
                continue;
            };
            let Some(option) = may.get(name) else {
                continue;
            };
            let (name, option) = (name.as_str().into(), option.as_str().into());
            let conclusion = whole.to_string().into();
            return Err(match key {
                Some(key) => CollectedError::MayBeNothing {
                    name,
                    option,
                    conclusion,
                    key: key.into(),
                },
                None => CollectedError::NothingLeftOut {
                    name,
                    option,
                    conclusion,
                },
            });
        }
        Ok(())
    }
    walk(whole, (whole, may, optional::expands(whole)), Place::Other)?;
    // With all of it left out, something is still asserted.
    let least = optional::settled(whole, &|name| may.contains_key(name).then_some(false));
    if optional::asserts_nothing(&least) && !optional::asserts_nothing(whole) {
        return Err(CollectedError::NothingAsserted {
            conclusion: whole.to_string().into(),
        });
    }
    Ok(())
}

/// The variables only a key that may be left out binds, with its
/// pattern: `named` is what each premise that must hold names.
fn unrequired<'a>(named: impl Iterator<Item = &'a Named> + Clone) -> BTreeMap<String, String> {
    let mut optional: BTreeMap<String, String> = named
        .clone()
        .flat_map(|named| named.optional.iter().cloned())
        .collect();
    for name in named.flat_map(|named| &named.required) {
        optional.remove(name);
    }
    optional
}

/// The variables of a rule about syntax that may hold nothing where the
/// rule holds: those under `(option …)` that nothing else in `when`,
/// what must hold, names.
pub(crate) fn may_be_nothing<'a>(when: impl Iterator<Item = &'a Syntax>) -> BTreeSet<String> {
    let mut walk = Premises {
        syntax: true,
        ..Premises::default()
    };
    let read: Vec<Named> = when
        .map(|form| {
            let mut named = Named::default();
            walk.read(form, false, &mut named);
            named
        })
        .collect();
    unrequired(read.iter()).into_keys().collect()
}

/// Refuse a rule that uses a variable of `... PATTERN` for anything but
/// writing it back under `...` in what it concludes, or that concludes a
/// variable that may hold nothing: `when` are what must hold, `unless`
/// what must not, `conclusions` what the rule asserts, retracts or concludes. See the [module](self).
pub(crate) fn check<'a>(
    over: Over,
    when: impl Iterator<Item = &'a Syntax>,
    unless: impl Iterator<Item = &'a Syntax>,
    conclusions: impl Iterator<Item = &'a Syntax>,
) -> Result<(), CollectedError> {
    let mut walk = Premises {
        syntax: over == Over::Syntax,
        ..Premises::default()
    };
    let mut must = 0;
    let read: Vec<(&Syntax, Named)> = when
        .inspect(|_| must += 1)
        .chain(unless)
        .map(|form| {
            let mut named = Named::default();
            walk.read(form, false, &mut named);
            (form, named)
        })
        .collect();
    if let Some(unaligned) = walk.unaligned {
        return Err(unaligned);
    }
    // The engine refuses such a variable of a rule over data itself, and
    // reads an optional premise, which this does not.
    let may = match over {
        Over::Syntax => unrequired(read[..must].iter().map(|(_, named)| named)),
        Over::Data => BTreeMap::new(),
    };
    if walk.parts == 0 && may.is_empty() {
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
        if !may.is_empty() {
            left_out(whole, &may)?;
        }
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
