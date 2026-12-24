//! A record written into a claim of one, where what the rule reads does not
//! say that it fits ([`misfit`]): a record written whole, `(?t :out/r* ?v)`,
//! that has other members than the claim's, and one written by its members
//! that may lack a member the claim requires.
//!
//! What is read is asked of every premise at once: a record several premises
//! bind is one each of them describes, so it has the members any of them
//! requires, none that one of them does not name, and each of the types they
//! all give it. The refusal says a way to write the rule that is taken.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use super::claim::{Claim, Field, Relations, Type};
use super::resolve::{claim_of, constant_tied_to, defined_type, given_a_case, tied_to};
use super::view::{Bound, met, unelected, unfit};
use super::{fact_parts, formula_parts, member, option};
use crate::Mistyped;
use crate::pattern::REST;
use crate::syntax::Syntax;

/// The members of a record, as a claim types them.
type Members = [(String, Field)];

/// What a rule binds: its premises, the type each variable is read as by what
/// is written of the relations, what a `coalesce` gives left out, and those
/// relations.
pub(crate) struct Read<'a> {
    premises: &'a [Syntax],
    types: Cow<'a, BTreeMap<String, Bound>>,
    relations: &'a Relations,
}

/// What one premise says of a member of a record.
struct Said {
    /// What the member holds; `None` where nothing is said of it.
    held: Option<Bound>,
    /// What a `coalesce` may give it, each of which it may be.
    given: Vec<Bound>,
    /// The variable that gives it, in a record written out.
    variable: Option<String>,
    /// Whether the record may lack it.
    optional: bool,
}

/// What one premise says of a record: every member it may have.
type Record = BTreeMap<String, Said>;

/// Why a record is not one the claim describes.
enum Why {
    /// It may have this member, which the claim does not name.
    Unnamed(String),
    /// It may lack this member, which the claim requires.
    May(String),
    /// It never has this member, which the claim requires.
    Lacks(String),
    /// This member is a value of another type than the claim's.
    Other(String, String),
    /// This member is not known to be of the claim's type, as one read as
    /// `any` is not: a member written by name is narrowed to the claim's type
    /// when the rule runs, and one inside a record is not. Or it is not known
    /// to be a case of the claim's listing.
    Open(String, String),
    /// It is no record.
    No(String),
    /// No value is of every type it is read as.
    Never,
}

/// The refusal of the fact `write`, which writes `value` into `claim`, or
/// retracts it: where the claim takes a record and what is read of the record
/// written does not say that it fits. A claim no document writes, a concept's,
/// says nothing of what fits.
pub(crate) fn misfit(
    write: &Syntax,
    value: &Syntax,
    claim: &Claim,
    retracted: bool,
    read: &Read,
) -> Option<Mistyped> {
    let Type::Record(declared) = claim.written() else {
        return None;
    };
    let write = Write {
        form: write,
        takes: claim.written(),
        declared,
        retracted,
    };
    match option(value).unwrap_or(value) {
        Syntax::Variable(name) => write.whole(name, read, &mut BTreeSet::new()),
        // A retraction names some of the members, and takes back every
        // record that has them.
        Syntax::Map(entries) if !retracted => write
            .declared
            .iter()
            .filter(|(_, field)| !field.optional)
            .find_map(|(name, _)| match written(entries, name)? {
                Syntax::Variable(variable) if read.may_miss(variable) => {
                    let bound = read.types.get(variable);
                    Some(write.refused(variable, bound, write.absent(name, variable)))
                }
                _ => None,
            }),
        _ => None,
    }
}

/// A fact that writes a record into a claim of one, or retracts it.
struct Write<'a> {
    form: &'a Syntax,
    /// What the claim takes, and its members.
    takes: &'a Type,
    declared: &'a Members,
    retracted: bool,
}

impl Write<'_> {
    /// The refusal of the record `?name`, written whole, or of what a
    /// `coalesce` gives it, those asked before among `asked`.
    fn whole(&self, name: &str, read: &Read, asked: &mut BTreeSet<String>) -> Option<Mistyped> {
        if !asked.insert(name.to_string()) {
            return None;
        }
        let bound = read
            .types
            .get(name)
            .filter(|bound| **bound != Bound::Typed(Type::Any));
        let sources = read.sources(name);
        if !sources.is_empty() {
            // It is the source or the fallback, so each has to fit, unless
            // another premise reads it as one that does.
            if bound.is_some_and(|bound| self.other(name, bound, read).is_none()) {
                return None;
            }
            return sources.into_iter().find_map(|value| match value {
                Syntax::Variable(given) => self.whole(given, read, asked),
                value => self.other(name, &Bound::Written(value.clone()), read),
            });
        }
        match bound {
            Some(bound) => self.other(name, bound, read),
            None => match read.through(name) {
                Some(concept) => self.unknown(name, concept, read),
                None => self.anything(name, read),
            },
        }
    }

    /// The refusal of `?name`, a record read whole through `concept`, for
    /// which no claim is written.
    fn unknown(&self, name: &str, concept: &Claim, read: &Read) -> Option<Mistyped> {
        let mut why =
            "no claim says which members the concept it is read through gives it".to_string();
        if !self.retracted {
            // Of a record inside the one it concludes, or what a pattern of
            // it leaves, the definitions are not asked.
            let known = read
                .is_whole(name, concept)
                .then(|| read.concluded(concept))
                .flatten();
            // What the definitions known here conclude is not what the check
            // of a member read by name goes by, so it is read as any there.
            let named: Option<Vec<(String, Field)>> = known.as_ref().map(|known| {
                let any = |(name, field): &(String, Field)| {
                    let (kind, optional) = (Type::Any, field.optional);
                    (name.clone(), Field { kind, optional })
                };
                known.iter().map(any).collect()
            });
            let way = read.by_name(name, self.declared, named.as_deref());
            let misfit = known
                .as_ref()
                .and_then(|known| unfitted(self.declared, &[record_of(known)], read));
            if let Some(Why::Lacks(member)) = &misfit {
                return Some(self.refused(
                    name,
                    None,
                    self.said(name, &format!("{why}; {}", bound_apart(member))),
                ));
            }
            let claim = known
                .filter(|_| misfit.is_none())
                .and_then(|known| written_claim(concept, &known, read))
                .map(|claim| format!("write a claim for the concept before it, `{claim}`"));
            let ways: Vec<String> = way.into_iter().chain(claim).collect();
            if !ways.is_empty() {
                why = format!("{why}; {}", ways.join(", or "));
            }
        }
        Some(self.refused(name, None, self.said(name, &why)))
    }

    /// The refusal of `?name`, a value read through a claim of `any`, which
    /// need not be a record.
    fn anything(&self, name: &str, read: &Read) -> Option<Mistyped> {
        let mut why = "it is read as any value".to_string();
        if !self.retracted
            && let Some(way) = read.by_name(name, self.declared, None)
        {
            why = format!("{why}; {way}");
        }
        Some(self.refused(name, None, self.said(name, &why)))
    }

    /// The refusal of `?name`, a value held as `bound`, where that does not
    /// say that it is a record the claim describes.
    fn other(&self, name: &str, bound: &Bound, read: &Read) -> Option<Mistyped> {
        let mut records = Vec::new();
        let why = match read.records(bound, &mut records) {
            Some(other) => Why::No(other),
            None => unfitted(self.declared, &records, read)?,
        };
        if self.retracted {
            let why = why.said(self.declared);
            return Some(self.refused(name, Some(bound), self.said(name, &why)));
        }
        // A record written out may lack a member its variable does.
        if let Why::May(lacked) = &why
            && let Some(variable) = records
                .iter()
                .find_map(|record| record.get(lacked)?.variable.as_deref())
        {
            return Some(self.refused(name, Some(bound), self.absent(lacked, variable)));
        }
        let way = why.way(name, self.declared, &records, read);
        let why = format!("{}{way}", why.said(self.declared));
        Some(self.refused(name, Some(bound), self.said(name, &why)))
    }

    /// What is said of `?name`, a record that does not fit, and why.
    fn said(&self, name: &str, why: &str) -> String {
        let takes = self.takes.form();
        match self.retracted {
            true => format!(
                "retracts ?{name} whole, where its claim takes {takes}: {why}; read the record \
                 through the claim it is retracted from, `{}`",
                self.form
            ),
            false => format!("writes ?{name} whole, where its claim takes {takes}: {why}"),
        }
    }

    /// What is said of the member `name`, which the claim requires and
    /// `?variable`, read under `option` alone, gives, and the ways out.
    fn absent(&self, name: &str, variable: &str) -> String {
        let kind = self
            .declared
            .iter()
            .find(|(known, _)| known == name)
            .map_or(&Type::Any, |(_, field)| &field.kind);
        format!(
            "writes the member `:{name}` from ?{variable}, which may be missing, and the claim \
             requires it: type it `:{name} (option {})` in the claim, or read ?{variable} \
             without `option`",
            kind.form()
        )
    }

    /// The refusal of `?variable`, held as `bound`, saying `whole`.
    fn refused(&self, variable: &str, bound: Option<&Bound>, whole: String) -> Mistyped {
        Mistyped {
            write: self.form.to_string(),
            variable: format!("?{variable}"),
            declared: self.takes.form().to_string(),
            bound: bound.map_or_else(|| "any".to_string(), Bound::said),
            folds: false,
            whole: Some(whole),
        }
    }
}

/// The value `entries`, a record written out, gives the member `name`.
fn written<'a>(entries: &'a [(Syntax, Syntax)], name: &str) -> Option<&'a Syntax> {
    let (_, value) = entries.iter().find(|(key, _)| member(key) == Some(name))?;
    Some(option(value).unwrap_or(value))
}

/// A record of `members`, as what one premise says of it.
fn record_of(members: &Members) -> Record {
    members
        .iter()
        .map(|(name, field)| {
            (
                name.clone(),
                Said {
                    held: Some(Bound::Typed(field.kind.clone())),
                    given: Vec::new(),
                    variable: None,
                    optional: field.optional,
                },
            )
        })
        .collect()
}

/// Why a record each of `records` describes need not be one of `declared`,
/// or `None` where every such record is: it has each member the claim
/// requires, none it does not name, and each of a type the claim's holds. What
/// no rewriting by name mends is said first.
fn unfitted(declared: &Members, records: &[Record], read: &Read) -> Option<Why> {
    let has = |name: &str| records.iter().all(|record| record.contains_key(name));
    let must = |name: &str| {
        records
            .iter()
            .any(|record| record.get(name).is_some_and(|said| !said.optional))
    };
    let named: BTreeSet<&String> = records.iter().flat_map(|record| record.keys()).collect();
    if named.iter().any(|name| must(name) && !has(name)) {
        return Some(Why::Never);
    }
    let (mut lacks, mut other, mut open, mut may) = (None, None, None, None);
    for (name, field) in declared {
        if !has(name) {
            if !field.optional {
                lacks.get_or_insert_with(|| Why::Lacks(name.clone()));
            }
            continue;
        }
        if !field.optional && !must(name) {
            may.get_or_insert_with(|| Why::May(name.clone()));
        }
        let said = || records.iter().filter_map(|record| record.get(name));
        let tied = |listing: &[String]| {
            said()
                .filter_map(|said| said.variable.as_deref())
                .any(|variable| given_a_case(variable, listing, read.premises))
        };
        let held = met(said().filter_map(|said| said.held.clone()).collect());
        // What a `coalesce` gives is any of its values, so each has to fit,
        // unless another premise reads it as one that does.
        let known = !matches!(held, None | Some(Bound::Typed(Type::Any)));
        let given = || said().filter(|said| !said.given.is_empty());
        let misfit = |given: &Bound| other_value(name, &field.kind, Some(given), &tied);
        let fits = |said: &Said| said.given.iter().all(|given| misfit(given).is_none());
        let why = match other_value(name, &field.kind, held.as_ref(), &tied) {
            None if known => None,
            _ if given().any(fits) => None,
            why if known => why,
            why => given()
                .find_map(|said| said.given.iter().find_map(misfit))
                .or(why),
        };
        match why {
            Some(why @ Why::Open(..)) => {
                open.get_or_insert(why);
            }
            Some(why) => {
                other.get_or_insert(why);
            }
            None => {}
        }
    }
    let unnamed = named
        .into_iter()
        .find(|name| has(name) && !declared.iter().any(|(known, _)| known == *name))
        .map(|name| Why::Unnamed(name.clone()));
    lacks.or(other).or(open).or(may).or(unnamed)
}

/// What to write of a record that never has a value of the claim's for
/// `member`.
fn bound_apart(member: &str) -> String {
    format!(
        "write the record by its members, with `:{member}` bound by a premise that reads a \
         value of its type"
    )
}

/// Why the member `name`, a value `held` describes, need not be of the type
/// `kind`, or `None` where it is; `tied` says whether an equality gives it a
/// case of a listing.
fn other_value(
    name: &str,
    kind: &Type,
    held: Option<&Bound>,
    tied: &dyn Fn(&[String]) -> bool,
) -> Option<Why> {
    if let Some(bound) = held.and_then(|held| unfit(kind, held)) {
        let bound = match held {
            // A case the listing does not list is said as written.
            Some(Bound::Written(case)) if case.as_label().is_some() => format!("`{case}`"),
            _ => bound,
        };
        return Some(Why::Other(name.to_string(), bound));
    }
    let known = match kind {
        Type::Any => true,
        Type::Enum(listing) => held.is_some_and(|held| cases(listing, held)) || tied(listing),
        _ => !matches!(held, None | Some(Bound::Typed(Type::Any))),
    };
    if known {
        return None;
    }
    let bound = held.map_or_else(|| "any".to_string(), Bound::said);
    Some(Why::Open(name.to_string(), bound))
}

/// Whether every value `held` describes is a case of `listing`.
fn cases(listing: &[String], held: &Bound) -> bool {
    match held {
        Bound::Typed(Type::Enum(cases)) => cases.iter().all(|case| listing.contains(case)),
        Bound::Written(value) => value
            .as_label()
            .is_some_and(|case| listing.iter().any(|listed| listed == case)),
        Bound::All(kinds) => kinds
            .iter()
            .any(|kind| cases(listing, &Bound::Typed(kind.clone()))),
        Bound::Tied(each) => each.iter().any(|held| cases(listing, held)),
        _ => false,
    }
}

impl Why {
    /// What is said of it, the claim taking `declared`.
    fn said(&self, declared: &Members) -> String {
        let takes = |name: &str| {
            declared
                .iter()
                .find(|(known, _)| known == name)
                .map_or_else(String::new, |(_, field)| field.kind.form().to_string())
        };
        match self {
            Why::Unnamed(name) => format!(
                "a record read so may have the member `:{name}`, which the claim does not name"
            ),
            Why::May(name) => {
                format!("a record read so may lack the member `:{name}`, which the claim requires")
            }
            Why::Lacks(name) => {
                format!("a record read so has no member `:{name}`, which the claim requires")
            }
            Why::Other(name, held) | Why::Open(name, held) => format!(
                "the member `:{name}` of a record read so is {held}, and the claim's is {}",
                takes(name)
            ),
            Why::No(held) => format!("it is {held}, which is no record"),
            Why::Never => {
                "no record is of every type it is read as, so the rule would conclude nothing"
                    .to_string()
            }
        }
    }

    /// A way to write the rule that is taken, after what is said.
    fn way(&self, name: &str, declared: &Members, records: &[Record], read: &Read) -> String {
        let bind = |member: &str| format!("; {}", bound_apart(member));
        match self {
            Why::Lacks(member) | Why::Other(member, _) => return bind(member),
            Why::No(_) => return "; write a record, by its members".to_string(),
            Why::Never => return String::new(),
            Why::May(_) | Why::Unnamed(_) | Why::Open(..) => {}
        }
        // What every premise says it may have.
        let known: Vec<(String, Field)> = declared
            .iter()
            .filter(|(name, _)| records.iter().all(|record| record.contains_key(name)))
            .map(|(name, _)| {
                let held = records
                    .iter()
                    .filter_map(|record| record.get(name)?.held.clone())
                    .collect();
                let kind = match met(held) {
                    Some(Bound::Typed(kind)) => kind,
                    _ => Type::Any,
                };
                (
                    name.clone(),
                    Field {
                        kind,
                        optional: false,
                    },
                )
            })
            .collect();
        read.by_name(name, declared, Some(&known))
            .map(|way| format!("; {way}"))
            .unwrap_or_default()
    }
}

impl<'a> Read<'a> {
    /// What `premises` bind, `types` the type each variable is read as.
    pub(crate) fn new(
        premises: &'a [Syntax],
        types: &'a BTreeMap<String, Bound>,
        relations: &'a Relations,
    ) -> Self {
        let coalesced =
            |premise: &Syntax| matches!(formula_parts(premise), Some((_, "coalesce", _)));
        let types = match premises.iter().any(coalesced) {
            false => Cow::Borrowed(types),
            true => {
                let others: Vec<Syntax> = premises
                    .iter()
                    .filter(|premise| !coalesced(premise))
                    .cloned()
                    .collect();
                Cow::Owned(super::view::types_checked(
                    &others,
                    relations,
                    Claim::written,
                ))
            }
        };
        Read {
            premises,
            types,
            relations,
        }
    }

    /// The sources and the fallbacks of each `coalesce` that gives
    /// `variable`, or one tied to it by an equality: it is one of them. In
    /// the order of their text, whatever order the premises are in.
    fn sources(&self, variable: &str) -> Vec<&'a Syntax> {
        let tied = tied_to(variable, self.premises);
        let mut given: Vec<&Syntax> = self
            .premises
            .iter()
            .filter_map(|premise| match formula_parts(premise)? {
                (Syntax::Map(entries), "coalesce", Syntax::Variable(result))
                    if tied.contains(result.as_str()) =>
                {
                    Some(entries.iter().map(|(_, value)| value))
                }
                _ => None,
            })
            .flatten()
            .collect();
        given.sort_by_key(|value| value.to_string());
        given
    }

    /// What `variable` may be where a `coalesce` gives it, through as many as
    /// give one another; nothing where none does.
    fn given(&self, variable: &str) -> Vec<Bound> {
        let mut asked = BTreeSet::from([variable]);
        let mut open = self.sources(variable);
        let mut found = Vec::new();
        while let Some(value) = open.pop() {
            match value {
                Syntax::Variable(name) => {
                    if !asked.insert(name) {
                        continue;
                    }
                    let further = self.sources(name);
                    match further.is_empty() {
                        true => found.push(
                            self.types
                                .get(name)
                                .cloned()
                                .unwrap_or(Bound::Typed(Type::Any)),
                        ),
                        false => open.extend(further),
                    }
                }
                value => found.push(Bound::Written(value.clone())),
            }
        }
        found
    }

    /// What each premise that binds a value held as `bound` says of the
    /// record it is, or what it is read as that is no record. One read as
    /// `any` says nothing.
    fn records(&self, bound: &Bound, found: &mut Vec<Record>) -> Option<String> {
        match bound {
            Bound::Typed(Type::Any) => None,
            Bound::Typed(Type::Record(members)) => {
                found.push(record_of(members));
                None
            }
            Bound::Typed(kind) => Some(kind.form().to_string()),
            Bound::All(kinds) => kinds
                .iter()
                .find_map(|kind| self.records(&Bound::Typed(kind.clone()), found)),
            Bound::Tied(each) => each.iter().find_map(|bound| self.records(bound, found)),
            Bound::Written(Syntax::Map(entries)) => {
                let said = |value: &Syntax| match option(value).unwrap_or(value) {
                    Syntax::Variable(variable) => Said {
                        held: self.types.get(variable).cloned(),
                        given: self.given(variable),
                        variable: Some(variable.clone()),
                        optional: self.may_miss(variable),
                    },
                    value => Said {
                        held: Some(Bound::Written(value.clone())),
                        given: Vec::new(),
                        variable: None,
                        optional: false,
                    },
                };
                found.push(
                    entries
                        .iter()
                        .filter_map(|(key, value)| Some((member(key)?.to_string(), said(value))))
                        .collect(),
                );
                None
            }
            bound => Some(bound.said()),
        }
    }

    /// Whether `variable` may be bound to nothing: every premise that names
    /// it, or one tied to it by an equality, is a fact that reads it under
    /// `option`, that equality, or a record written out that holds it. Any
    /// other premise holds of a value alone.
    fn may_miss(&self, variable: &str) -> bool {
        fn under(value: &Syntax, name: &str, optional: bool) -> Option<bool> {
            if let Some(inner) = option(value) {
                return under(inner, name, true);
            }
            match value {
                Syntax::Variable(known) => (known == name).then_some(optional),
                Syntax::Map(entries) => entries
                    .iter()
                    .filter_map(|(key, value)| {
                        under(key, name, false).or_else(|| under(value, name, optional))
                    })
                    .reduce(|one, other| one && other),
                Syntax::Application(operator, operand) => std::iter::once(&**operator)
                    .chain(&operand.items)
                    .chain(operand.terms.values())
                    .filter_map(|part| under(part, name, optional))
                    .reduce(|one, other| one && other),
                Syntax::Tuple(items) => items
                    .iter()
                    .filter_map(|item| under(item, name, optional))
                    .reduce(|one, other| one && other),
                _ => None,
            }
        }
        if constant_tied_to(variable, self.premises).is_some() {
            return false;
        }
        let mut read = false;
        for name in tied_to(variable, self.premises) {
            for premise in self.premises {
                if let Some((left, "=", right)) = formula_parts(premise) {
                    let kept =
                        |value: &Syntax| matches!(value, Syntax::Variable(_) | Syntax::Map(_));
                    if kept(left) && kept(right) {
                        continue;
                    }
                }
                // The source of a `coalesce` may be missing; what it gives is
                // not.
                if let Some((Syntax::Map(_), "coalesce", result)) = formula_parts(premise) {
                    match under(result, name, false) {
                        Some(_) => return false,
                        None => continue,
                    }
                }
                match under(premise, name, false) {
                    Some(true) => read = true,
                    Some(false) => return false,
                    None => {}
                }
            }
        }
        read
    }

    /// The concept with no written claim that `variable`, or one tied to it
    /// by an equality, is read whole through, or what is left of a pattern of
    /// it is: the first by its claim's text where there are several, whatever
    /// order the premises are in.
    fn through(&self, variable: &str) -> Option<&'a Claim> {
        let tied = tied_to(variable, self.premises);
        let holds = |value: &Syntax| match option(value).unwrap_or(value) {
            Syntax::Variable(name) => tied.contains(name.as_str()),
            Syntax::Map(entries) => entries.iter().any(|(_, value)| {
                let value = option(value).unwrap_or(value);
                matches!(value, Syntax::Variable(name) if tied.contains(name.as_str()))
            }),
            _ => false,
        };
        self.premises
            .iter()
            .map(unelected)
            .filter_map(|premise| {
                let (_, _, value) = fact_parts(&premise)?;
                let claim = claim_of(&premise, self.relations)?;
                (claim.concept && holds(&value)).then_some(claim)
            })
            .min_by_key(|claim| (claim.name.clone(), claim.to_write()))
    }

    /// Whether `variable`, or one tied to it by an equality, is the whole
    /// value a premise reads of `concept`.
    fn is_whole(&self, variable: &str, concept: &Claim) -> bool {
        let tied = tied_to(variable, self.premises);
        self.premises.iter().map(unelected).any(|premise| {
            let Some((_, _, value)) = fact_parts(&premise) else {
                return false;
            };
            matches!(
                option(&value).unwrap_or(&value),
                Syntax::Variable(name) if tied.contains(name.as_str())
            ) && claim_of(&premise, self.relations)
                .is_some_and(|claim| (&claim.name, &claim.the) == (&concept.name, &concept.the))
        })
    }

    /// The members the definitions of `concept` held here give its record,
    /// in one order whatever order they are in; `None` where one gives a
    /// value that is no record, or none is held.
    fn concluded(&self, concept: &Claim) -> Option<Vec<(String, Field)>> {
        let of = (concept.name.clone(), concept.the.clone());
        let mut each = self
            .relations
            .defined()
            .get(&of)?
            .iter()
            .map(|definition| defined_type(definition, self.relations).bounded());
        let first = each.next()?;
        match each.fold(first, |all, next| super::claim::between(&all, &next)) {
            Type::Record(members) if !members.is_empty() => Some(members),
            _ => None,
        }
    }

    /// How to read `variable`, a record, by the members `declared` names and
    /// write them so, `known` the members it is read to have; `None` where it
    /// is elected, which no pattern reads, has none of them, or never has one
    /// the claim requires.
    fn by_name(
        &self,
        variable: &str,
        declared: &Members,
        known: Option<&Members>,
    ) -> Option<String> {
        let tied = tied_to(variable, self.premises);
        let elected = self.premises.iter().any(|premise| {
            let bare = unelected(premise);
            bare != *premise
                && fact_parts(&bare).is_some_and(|(_, _, value)| {
                    matches!(&value, Syntax::Variable(name) if tied.contains(name.as_str()))
                })
        });
        if elected {
            return None;
        }
        let mut reads = Vec::new();
        let mut writes = Vec::new();
        for (name, field) in declared {
            let held = known.map(|known| known.iter().find(|(known, _)| known == name));
            // One the record never has is left out where the claim lets it,
            // and has no read by name where it does not.
            if matches!(held, Some(None)) {
                match field.optional {
                    true => continue,
                    false => return None,
                }
            }
            let held = held.flatten().map(|(_, field)| &field.kind);
            let read = match (&field.kind, held) {
                (Type::Enum(listing), Some(Type::Enum(cases)))
                    if cases.iter().all(|case| listing.contains(case)) =>
                {
                    format!("?{name}")
                }
                (Type::Enum(_), _) => format!("({} ?{name})", field.kind.form()),
                // One not read as a type is read as the claim's: a pattern
                // over a value of `any` is not narrowed to it.
                (Type::Word(_) | Type::Keyword, None | Some(Type::Any)) => {
                    format!("({} ?{name})", field.kind.form())
                }
                _ => format!("?{name}"),
            };
            // An optional member is written under `option` too: a rule that
            // writes it bare leaves out the records without it.
            let (read, write) = match field.optional {
                true => (format!("(option {read})"), format!("(option ?{name})")),
                false => (read, format!("?{name}")),
            };
            reads.push(format!(":{name} {read}"));
            writes.push(format!(":{name} {write}"));
        }
        if reads.is_empty() {
            return None;
        }
        Some(format!(
            "read its members by name, `{{{}}}`, and write them so, `{{{}}}`",
            reads.join(" "),
            writes.join(" ")
        ))
    }
}

/// The claim to write for `concept`, whose record has the members `known`,
/// where the notation takes one: every definition gives the same members, so
/// each fits it, and each member is of a type a claim says.
fn written_claim(concept: &Claim, known: &Members, read: &Read) -> Option<String> {
    let names: Vec<&String> = known.iter().map(|(name, _)| name).collect();
    let of = (concept.name.clone(), concept.the.clone());
    let same = read.relations.defined().get(&of)?.iter().all(|definition| {
        matches!(
            defined_type(definition, read.relations),
            Type::Record(members) if members.iter().map(|(name, _)| name).eq(names.iter().copied())
        )
    });
    if !same || known.iter().any(|(_, field)| field.kind == Type::Any) {
        return None;
    }
    let kind = Type::Record(known.to_vec());
    Type::read(&kind.form()).ok()?;
    Some(concept.to_write_as(&kind))
}

/// What is left of each pattern of a claimed record among `premises`, `{:a ?a
/// ... ?v}`: the variable and a record of the members the pattern does not
/// name.
pub(crate) fn rests(premises: &[Syntax], relations: &Relations) -> Vec<(String, Type)> {
    let rest = |key: &Syntax| matches!(key, Syntax::Reference(name) if name == REST);
    premises
        .iter()
        .filter_map(|premise| {
            let (_, _, value) = fact_parts(premise)?;
            let Syntax::Map(entries) = &value else {
                return None;
            };
            let (_, Syntax::Variable(variable)) = entries.iter().find(|(key, _)| rest(key))? else {
                return None;
            };
            let Type::Record(members) = claim_of(premise, relations)?.written() else {
                return None;
            };
            let left = members
                .iter()
                .filter(|(name, _)| !entries.iter().any(|(key, _)| member(key) == Some(name)))
                .cloned()
                .collect();
            Some((variable.clone(), Type::Record(left)))
        })
        .collect()
}
