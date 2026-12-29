//! Which claim of each name a form was written by, told from the body of the
//! rule the form came to.
//!
//! The body has a slot for each relation the form reads or writes: the
//! attribute, and the type its author claimed it with. So the claim of each name
//! is told by itself, and those of several names are not multiplied, however
//! many a peer wrote. Two names of a form are not taken for one attribute while
//! each can have its own: a peer may claim my names over each other's
//! attributes, and the types then say nothing.

use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::{Entity, Value};
use dialog_query::type_system::Type as Kind;
use dialog_query::types::Type as Corpus;
use dialog_query::{DeductiveRule, InductiveRule};
use serde_json::{Value as Json, json};

use super::bare;
use crate::Syntax;
use crate::compile::sized_number;
use crate::phase::claim::{Claim, Type, as_number, number};
use crate::phase::{fact_parts, member, option, typed, written_type};
use crate::primitive::type_uri;

/// One place of a stored rule that reads or writes an attribute.
struct Slot {
    the: String,
    /// Whether every value is read or written there, and not the last.
    many: bool,
    /// Whether it is read, and not written.
    read: bool,
    holds: Holds,
}

/// What a slot says of its value.
enum Holds {
    /// The term of a read.
    Term(Json),
    /// The type of a field, where it has one: of a number or a boolean.
    Field(Option<String>),
}

/// The slots of a stored rule.
pub(super) struct Slots(Vec<Slot>);

impl Slots {
    /// Those of `rule`, by the one of `bodies` that is its own. `None` where
    /// this release reads none of them.
    pub(super) fn of(rule: &Entity, bodies: &[Value]) -> Option<Self> {
        let body = bodies.iter().find_map(|body| {
            let Value::Bytes(body) = body else {
                return None;
            };
            let deduces = DeductiveRule::decode(body).ok();
            let deduces = deduces.filter(|body| body.stored_as(rule));
            if let Some(body) = deduces {
                return serde_json::to_value(&body).ok();
            }
            let induces = InductiveRule::decode(body).ok();
            let induces = induces.filter(|body| body.stored_as(rule))?;
            serde_json::to_value(&induces).ok()
        })?;
        let mut slots = Vec::new();
        Self::read(&body, false, &mut slots);
        Some(Slots(slots))
    }

    /// Those of `body`, where a premise stands if `premise`.
    fn read(body: &Json, premise: bool, slots: &mut Vec<Slot>) {
        let many = |of: &Json| of["cardinality"].as_str() == Some("many");
        match body {
            Json::Array(items) => items
                .iter()
                .for_each(|item| Self::read(item, premise, slots)),
            Json::Object(entries) => {
                if let Some(the) = body["assert"]["the"]["symbol:"].as_str() {
                    slots.push(Slot {
                        the: the.to_string(),
                        many: many(&body["assert"]),
                        read: premise,
                        holds: Holds::Term(body["where"]["is"].clone()),
                    });
                } else if let Some(the) = body["the"].as_str() {
                    slots.push(Slot {
                        the: the.to_string(),
                        many: many(body),
                        read: premise,
                        holds: Holds::Field(body["as"].as_str().map(str::to_string)),
                    });
                }
                for (key, entry) in entries {
                    Self::read(entry, premise || key == "when", slots);
                }
            }
            _ => {}
        }
    }

    /// How far the slots are from what `claim` gives where a form that writes
    /// `words` uses it as `uses` says: nothing where they are the same. `None`
    /// where no slot is of its attribute.
    fn far(&self, claim: &Claim, uses: &[Use], words: &BTreeSet<String>) -> Option<u32> {
        let indexed = claim.indexed(words);
        let of_claim = || self.0.iter().filter(|slot| indexed.contains(&slot.the));
        let kind = match &claim.value {
            Type::Keyed { value, .. } => value,
            kind => kind,
        };
        let nearest = |used: Option<&Use>| {
            let far = of_claim().map(|slot| {
                let many = used.is_some_and(|used| used.many != slot.many);
                let value = used.map(|used| &used.value);
                let held = match &slot.holds {
                    Holds::Field(of) => far_field(kind, of.as_deref()),
                    Holds::Term(term) => far_term(kind, value, term, slot.read),
                };
                held + if many { OTHER } else { SAME }
            });
            far.min()
        };
        match uses {
            [] => nearest(None),
            uses => {
                let each = uses.iter().map(|used| nearest(Some(used)));
                each.collect::<Option<Vec<_>>>()?.into_iter().max()
            }
        }
    }
}

const SAME: u32 = 0;
/// Another variable, which the engine may have named.
const NAMED: u32 = 1;
/// A type where the claim gives none: the rule may have it of elsewhere.
const NARROWED: u32 = 2;
/// Another type or value.
const OTHER: u32 = 8;

/// A place of a form that writes a name.
pub(super) struct Use {
    /// Whether the name is written with its star.
    many: bool,
    value: Syntax,
}

/// The facts of `trees`, by the name of the relation each is of.
pub(super) fn uses<'a>(trees: impl IntoIterator<Item = &'a Syntax>) -> BTreeMap<String, Vec<Use>> {
    fn read(tree: &Syntax, uses: &mut BTreeMap<String, Vec<Use>>) {
        if let Some((_, relation, value)) = fact_parts(tree)
            && let Some(name) = relation.as_label().filter(|name| name.contains('/'))
        {
            let used = Use {
                many: name.ends_with('*'),
                value,
            };
            uses.entry(bare(name).to_string()).or_default().push(used);
        }
        match tree {
            Syntax::Application(operator, operand) => {
                read(operator, uses);
                operand.items.iter().for_each(|item| read(item, uses));
                operand.terms.values().for_each(|item| read(item, uses));
            }
            Syntax::Map(entries) => entries.iter().for_each(|(_, value)| read(value, uses)),
            Syntax::Tuple(items) => items.iter().for_each(|item| read(item, uses)),
            Syntax::Said(form, _) => read(form, uses),
            _ => {}
        }
    }
    let mut uses = BTreeMap::new();
    trees.into_iter().for_each(|tree| read(tree, &mut uses));
    uses
}

/// The type a read of `kind` gives a variable, as a body has it: none for any
/// value, and for one kept whole.
fn read_as(kind: &Type) -> Option<Json> {
    let word = match kind {
        Type::Word(word) => word.as_str(),
        Type::Keyword | Type::Enum(_) => "entity",
        Type::Any | Type::Record(_) | Type::Keyed { .. } => return None,
    };
    word_as(word)
}

fn word_as(word: &str) -> Option<Json> {
    let kind = sized_number(word).or_else(|| {
        let corpus: Corpus = serde_json::from_value(json!(type_uri(word))).ok()?;
        Some(Kind::from(corpus))
    })?;
    serde_json::to_value(kind).ok()
}

/// How far a field of the type `of` is from one a claim of `kind` gives.
fn far_field(kind: &Type, of: Option<&str>) -> u32 {
    let claimed = match kind {
        Type::Word(word) => Some(type_uri(word)),
        _ => None,
    };
    match (claimed, of) {
        (Some(claimed), Some(of)) if claimed == of => SAME,
        // A field of a number or a boolean says so, and another does not.
        (Some(claimed), None) if !["text:", "entity:"].contains(&claimed.as_str()) => NARROWED,
        (_, None) => SAME,
        (None, Some(_)) => NARROWED,
        (Some(_), Some(_)) => OTHER,
    }
}

/// How far `term`, of a stored rule, is from what a claim of `kind` gives
/// where a form writes `value`, where that is known, and `read` says whether
/// the term is of a read.
fn far_term(kind: &Type, value: Option<&Syntax>, term: &Json, read: bool) -> u32 {
    if let Some(value) = value {
        if let Some(inner) = option(value) {
            return far_term(kind, Some(inner), term, read);
        }
        // The form says the type itself.
        if let Some((word, inner)) = typed(value) {
            return far_variable(word_as(word), Some(inner), term);
        }
        if let Some((_, inner)) = written_type(value) {
            return far_term(kind, Some(inner), term, read);
        }
        // A form that writes what the type does not take is refused.
        if kind.misfit(value).is_some() {
            return OTHER * 2;
        }
        match (value, kind) {
            // A number read under a claim of a number type is a variable of
            // that type, which an `=` ties to the number, and one read under
            // any other claim is the number (#1592). A release before that
            // wrote the number under either.
            (Syntax::Constant(written), kind)
                if read && written.data_type().is_number() && !term["?"].is_null() =>
            {
                return match kind {
                    Type::Word(word) if number(word) => far_variable(read_as(kind), None, term),
                    _ => OTHER,
                };
            }
            (Syntax::Constant(written), kind) => {
                let near = match kind {
                    Type::Word(word) => as_number(word, written),
                    _ => None,
                };
                let float = matches!(near.as_ref().unwrap_or(written), Value::Float(_));
                let far = if float == term.is_f64() { SAME } else { OTHER };
                let narrowed = matches!(kind, Type::Word(word) if number(word))
                    && read
                    && written.data_type().is_number();
                return if narrowed { far.max(NARROWED) } else { far };
            }
            (Syntax::Map(entries), Type::Record(fields)) => {
                let held = term["match"]["map"].as_array();
                let far = entries.iter().filter_map(|(key, value)| {
                    let name = member(key)?;
                    let (_, field) = fields.iter().find(|(field, _)| field == name)?;
                    let mut held = held?.iter();
                    let held = held.find(|entry| entry[0]["text:"].as_str() == Some(name));
                    Some(held.map_or(OTHER, |held| {
                        far_term(&field.kind, Some(value), &held[1], read)
                    }))
                });
                return far.max().unwrap_or(SAME);
            }
            (Syntax::Map(_), Type::Any) => {
                let held = term["match"]["map"].as_array().into_iter().flatten();
                let mut of_members = held.map(|entry| &entry[1]["?"]["type"]);
                return match of_members.any(|kind| !kind.is_null()) {
                    true => NARROWED,
                    false => SAME,
                };
            }
            _ => {}
        }
    }
    far_variable(read_as(kind), value, term)
}

/// How far `term` is from the variable or the blank `value` of the type `kind`.
fn far_variable(kind: Option<Json>, value: Option<&Syntax>, term: &Json) -> u32 {
    let variable = &term["?"];
    if variable.is_null() {
        // The value of a map or a list, or one the form says elsewhere.
        return match value {
            Some(Syntax::Variable(_) | Syntax::Blank) => OTHER,
            _ => SAME,
        };
    }
    let held = &variable["type"];
    let kind = match kind {
        Some(kind) if *held == kind => SAME,
        None if held.is_null() => SAME,
        None => NARROWED,
        Some(_) => OTHER,
    };
    let name = variable["name"].as_str();
    let named = match value {
        Some(Syntax::Variable(written)) => {
            let bare = |name: &str| name.trim_start_matches('?').to_string();
            name.is_some_and(|name| name == "this" || bare(name) == bare(written))
        }
        Some(Syntax::Blank) => name.is_none(),
        _ => true,
    };
    kind + if named { SAME } else { NAMED }
}

/// A name of a form, with its claims, each by what tells it apart.
pub(super) struct Named<'a> {
    pub(super) name: &'a str,
    pub(super) claims: Vec<(&'a Claim, String)>,
}

/// The claim of each name, by what tells it apart.
pub(super) type Way<'a> = BTreeMap<&'a str, &'a str>;

/// The ways a form may have been read where it came to a rule.
pub(super) struct Matched<'a> {
    /// How far the first of `likeliest` is from the rule, at the name
    /// furthest from it.
    pub(super) far: u32,
    /// The likeliest first. One for each distance there is between a claim and
    /// a rule and one more, so few however many the claims are.
    pub(super) likeliest: Vec<Way<'a>>,
    /// The first of those with the claim of one name another: as many as there
    /// are claims.
    pub(super) varied: Vec<Way<'a>>,
}

/// Which claim of each of `names` a form that uses them as `uses` says, and
/// writes `words`, was written by where it came to the rule of `slots`. A name
/// with no claim the rule stands on is not among them.
pub(super) fn matched<'a>(
    names: &'a [Named<'a>],
    uses: &BTreeMap<String, Vec<Use>>,
    words: &BTreeSet<String>,
    slots: &Slots,
) -> Matched<'a> {
    /// A claim a name may have been read by.
    struct May<'a> {
        far: u32,
        the: &'a str,
        told: &'a str,
    }
    let mut may: Vec<(&str, Vec<May<'a>>)> = Vec::new();
    for named in names {
        let used = uses.get(bare(named.name)).map_or(&[][..], Vec::as_slice);
        let claims = named.claims.iter().filter_map(|(claim, told)| {
            Some(May {
                far: slots.far(claim, used, words)?,
                the: &claim.the,
                told,
            })
        });
        let mut claims: Vec<May<'a>> = claims.collect();
        claims.sort_by_key(|may| may.far);
        if !claims.is_empty() {
            may.push((named.name, claims));
        }
    }
    let mut likeliest: Vec<(u32, Way<'a>)> = Vec::new();
    let mut add = |far: u32, way: Way<'a>| {
        if !likeliest.iter().any(|(_, found)| *found == way) {
            likeliest.push((far, way));
        }
    };
    // Each name an attribute of its own, none further than the furthest that
    // has to be.
    let far: BTreeSet<u32> = (may.iter())
        .flat_map(|(_, claims)| claims.iter().map(|may| may.far))
        .collect();
    for most in far {
        // The name that has each attribute, and by which of its claims.
        let mut taken: BTreeMap<&str, (usize, &str)> = BTreeMap::new();
        fn take<'a>(
            name: usize,
            most: u32,
            may: &[(&'a str, Vec<May<'a>>)],
            taken: &mut BTreeMap<&'a str, (usize, &'a str)>,
        ) -> bool {
            // The attributes reached, each by the name that asks for it.
            let mut from: BTreeMap<&str, (usize, &'a str)> = BTreeMap::new();
            let mut asking = vec![name];
            let mut free = None;
            'asking: while let Some(name) = asking.pop() {
                for claim in may[name].1.iter().filter(|may| may.far <= most) {
                    if from.contains_key(claim.the) {
                        continue;
                    }
                    from.insert(claim.the, (name, claim.told));
                    match taken.get(claim.the) {
                        Some((other, _)) => asking.push(*other),
                        None => {
                            free = Some(claim.the);
                            break 'asking;
                        }
                    }
                }
            }
            let Some(mut free) = free else {
                return false;
            };
            loop {
                let (by, told) = from[free];
                let had = taken.iter().find(|(_, (name, _))| *name == by);
                let had = had.map(|(the, _)| *the);
                if let Some(had) = had {
                    taken.remove(had);
                }
                taken.insert(free, (by, told));
                match had {
                    Some(had) if by != name => free = had,
                    _ => return true,
                }
            }
        }
        if (0..may.len()).all(|name| take(name, most, &may, &mut taken)) {
            let way = taken.values().map(|(name, told)| (may[*name].0, *told));
            add(most, way.collect());
        }
    }
    // The nearest of each, where two names are of one attribute.
    let nearest = may.iter().map(|(name, claims)| (*name, claims[0].told));
    let furthest = may.iter().map(|(_, claims)| claims[0].far).max();
    add(furthest.unwrap_or(SAME), nearest.collect());
    let far = likeliest[0].0;
    let likeliest: Vec<Way<'a>> = likeliest.into_iter().map(|(_, way)| way).collect();
    let mut varied = Vec::new();
    for (name, claims) in &may {
        for claim in claims {
            let mut way = likeliest[0].clone();
            way.insert(name, claim.told);
            if !likeliest.contains(&way) {
                varied.push(way);
            }
        }
    }
    Matched {
        far,
        likeliest,
        varied,
    }
}
