use crate::Blake3Hash;
use crate::history::Edition;
use crate::key::value_tail_bytes;
use crate::tree::{is_engine_written, is_reserved};
use crate::{Asset, Entity, Fact, Instruction, Relation, Value, ValueDataType};
use dialog_search_tree::Manifest;
use futures_util::Stream;
use hashbrown::{HashMap as FastMap, HashSet as FastSet};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::mem::take;
use std::num::NonZeroU64;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::vec::IntoIter;

/// A single write operation on an `(entity, attribute)` pair.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Change {
    /// Assert a value for an entity-attribute pair under the
    /// attribute's cardinality, which says what the write succeeds.
    /// Under [`Cardinality::Many`] the value is appended. Under
    /// [`Cardinality::One`] the cell's newest live claim, the claim a
    /// read returns, is retracted beside the value. Committed as
    /// [`Instruction::Assert`], which elects among the cell's stored
    /// claims in the tree write itself; a transactor settles it first
    /// against the candidates the tree cannot see.
    Assert(Value, Cardinality),
    /// Assert a number under cardinality one, through the number type its
    /// attribute declares. The cell is read through the type first, and
    /// where it reads as the value already nothing is written: an integer
    /// `4` leaves a stored `4.3` as it is, and `5` succeeds it. Otherwise it
    /// is an [`Assert`](Self::Assert) under [`Cardinality::One`]. Committed
    /// as [`Instruction::AssertThrough`]. The value is always a number.
    AssertThrough(Value, ValueDataType),
    /// Retract a value from an entity-attribute pair.
    Retract(Value),
    /// Retract a value as a read of the cell under the cardinality, and
    /// through the number type if any, returns it. Under
    /// [`Cardinality::One`] the claim that read returns goes where it is the
    /// value, as a stored `4.3` is an integer `4`, and nothing does where the
    /// read returns another. Under [`Cardinality::Many`] every claim that
    /// reads as the value goes. Which they are is known where the cell is
    /// read: a commit, and a read of a transaction, name them
    /// ([`Changes::name_retracted`]) and hold a [`Retract`](Self::Retract) of
    /// each instead. Made by [`retraction`](Self::retraction).
    RetractThrough(Value, Cardinality, Option<ValueDataType>),
}

impl Change {
    /// The value the change writes or retracts.
    pub fn value(&self) -> &Value {
        match self {
            Change::Assert(value, _)
            | Change::AssertThrough(value, _)
            | Change::Retract(value)
            | Change::RetractThrough(value, ..) => value,
        }
    }

    /// The value the change asserts, under either cardinality, through a
    /// number type or not. `None` of a retraction.
    pub fn asserted(&self) -> Option<&Value> {
        match self {
            Change::Assert(value, _) | Change::AssertThrough(value, _) => Some(value),
            Change::Retract(_) | Change::RetractThrough(..) => None,
        }
    }

    /// The cardinality the change asserts its value under. `None` of a
    /// retraction.
    pub fn cardinality(&self) -> Option<Cardinality> {
        match self {
            Change::Assert(_, cardinality) => Some(*cardinality),
            Change::AssertThrough(..) => Some(Cardinality::One),
            Change::Retract(_) | Change::RetractThrough(..) => None,
        }
    }

    /// The number type the change is made through, if any.
    pub fn lens(&self) -> Option<ValueDataType> {
        match self {
            Change::AssertThrough(_, lens) => Some(*lens),
            Change::RetractThrough(_, _, lens) => *lens,
            Change::Assert(..) | Change::Retract(_) => None,
        }
    }

    /// Whether the change is an assertion under cardinality one: one
    /// the transactor or the tree has to settle.
    pub fn elects(&self) -> bool {
        self.cardinality()
            .is_some_and(|cardinality| cardinality.elects())
    }

    /// The retraction of `is` from an attribute of `cardinality` that
    /// declares the type `lens`, if any: a [`Retract`](Self::Retract) of the
    /// value itself where a read under many gives each value as it is
    /// stored, and otherwise a [`RetractThrough`](Self::RetractThrough).
    pub fn retraction(is: Value, cardinality: Cardinality, lens: Option<ValueDataType>) -> Self {
        let lens = lens.filter(|lens| lens.compares(&is, Cardinality::One));
        match cardinality.elects() || lens.is_some() {
            true => Change::RetractThrough(is, cardinality, lens),
            false => Change::Retract(is),
        }
    }

    /// Whether the change is a retraction whose facts are not named yet
    /// ([`RetractThrough`](Self::RetractThrough)).
    pub fn unnamed(&self) -> bool {
        matches!(self, Change::RetractThrough(..))
    }

    /// The changes this one is, once the facts a
    /// [`RetractThrough`](Self::RetractThrough) takes are named: a retraction
    /// of each. It is none where the cell holds the value and a read under
    /// one returns another. Where the cell does not hold the value it is a
    /// retraction of the value itself, which hides one beneath a session
    /// layer that holds none and does nothing anywhere else. Every other
    /// change is itself.
    ///
    /// `held` is left as the change leaves the cell, for the one after it: of
    /// two retractions in a row the second takes the value the first left
    /// last. Two rules of a round read one cell, so each is named by itself.
    ///
    /// Of a write only the values of its own stratum count
    /// ([`Value::stratum`]); a retraction counts what a read of its value
    /// is compared with ([`HeldValues::read`]).
    pub fn named(self, held: &mut HeldValues) -> Vec<Change> {
        match &self {
            Change::RetractThrough(is, cardinality, lens) => {
                let reads = |value: &&Value| value.reads_through(is, *lens);
                let taken: Vec<Value> = match cardinality {
                    Cardinality::One => held
                        .read(is, *lens)
                        .filter(reads)
                        .cloned()
                        .into_iter()
                        .collect(),
                    Cardinality::Many => held.values().filter(reads).cloned().collect(),
                };
                // One the commit took out already is not the last, whether it
                // is still stored beneath what a read elects or not. A number
                // is one whatever it is stored as: a retraction of the integer
                // 4 would take out a stored natural 4.
                let is_it = |value: &Value| value.reads_as(is);
                let elected = *cardinality == Cardinality::One && held.gone.iter().any(is_it);
                if taken.is_empty() && !held.values().any(is_it) && !elected {
                    return vec![Change::Retract(is.clone())];
                }
                taken.iter().for_each(|value| held.remove(value));
                return taken.into_iter().map(Change::Retract).collect();
            }
            Change::Assert(is, _) | Change::AssertThrough(is, _) => {
                if self.elects() {
                    let lens = self.lens();
                    let read = held.last(is, lens);
                    let over = |value| lens.is_none() && held.values().next_back() != Some(value);
                    if read.is_some_and(|value| value.reads_through(is, lens) && !over(value)) {
                        return vec![self];
                    }
                    if let Some(newest) = held.last(is, None).cloned() {
                        held.remove(&newest);
                    }
                }
                held.write(is.clone());
            }
            Change::Retract(is) => held.remove(is),
        }
        vec![self]
    }

    /// Whether this is a retraction of one value that names a value of
    /// `held` a read of one does not return: another one is the last, so it
    /// takes nothing ([`named`](Self::named)).
    pub fn passes_over(&self, held: &HeldValues) -> bool {
        let Change::RetractThrough(is, Cardinality::One, lens) = self else {
            return false;
        };
        let reads = |value: &Value| value.reads_through(is, *lens);
        held.values().any(reads) && !held.read(is, *lens).is_some_and(reads)
    }
}

/// The values a cell holds as the writes of one commit go over it, in the
/// order an election puts them in, the one a read returns last
/// ([`Cardinality::ordered`]).
///
/// The writes of one commit stand equal, so which of them is last falls to
/// the value ([`Value::tiebreak`]), as it does in every read, and not to the
/// order they were made in.
#[derive(Debug, Clone, Default)]
pub struct HeldValues {
    /// The ones held before, in order.
    before: Vec<Value>,
    /// The ones the commit wrote, which stand past those.
    written: Vec<Value>,
    /// The ones the commit took out or replaced.
    gone: Vec<Value>,
}

impl From<Vec<Value>> for HeldValues {
    fn from(before: Vec<Value>) -> Self {
        Self {
            before,
            ..Self::default()
        }
    }
}

impl HeldValues {
    /// The values, the last one last.
    pub fn values(&self) -> impl DoubleEndedIterator<Item = &Value> {
        self.before.iter().chain(&self.written)
    }

    /// Whether the cell holds `value`. A number is one value whatever type it
    /// is written in: the store reads a signed 1 back as the natural it is.
    pub fn contains(&self, value: &Value) -> bool {
        self.values().any(|held| held.same_number(value))
    }

    /// The value a read of the stratum of `is` returns, of the ones `lens`
    /// sees.
    fn last(&self, is: &Value, lens: Option<ValueDataType>) -> Option<&Value> {
        let stratum = is.stratum();
        self.values().rfind(|value| {
            value.stratum() == stratum
                && lens.is_none_or(|lens| (*value).clone().viewed_as(lens).is_some())
        })
    }

    /// The value a read of `is` written out compares it with: the last of
    /// the ones `lens` sees where the attribute declares a type that reads
    /// `is` in its own way, and otherwise the last of all, of whatever
    /// type. So a retraction of a `5` takes nothing where a text was
    /// written after it, as a read of the `5` finds nothing there. A map, a
    /// tuple, a list or a set written out is a pattern, and is compared with
    /// the last of its own stratum, as a read of it elects among its shape.
    fn read(&self, is: &Value, lens: Option<ValueDataType>) -> Option<&Value> {
        match (lens, is) {
            (Some(_), _) | (None, Value::Composite(_)) => self.last(is, lens),
            (None, _) => self.values().next_back(),
        }
    }

    fn remove(&mut self, value: &Value) {
        if self.contains(value) {
            self.gone.push(value.clone());
        }
        self.before.retain(|held| !held.same_number(value));
        self.written.retain(|held| !held.same_number(value));
    }

    fn write(&mut self, value: Value) {
        self.remove(&value);
        self.gone.retain(|gone| !gone.same_number(&value));
        let at = self
            .written
            .iter()
            .position(|held| value_beats(held, &value));
        self.written.insert(at.unwrap_or(self.written.len()), value);
    }
}

/// How many claims an attribute's cell holds, which is what a write
/// through the attribute does: under [`Cardinality::One`] the cell holds
/// one claim, the newest, and a write succeeds it; under
/// [`Cardinality::Many`] the cell holds every claim written, and a write
/// adds one beside the others.
///
/// A batch carries it beside every assertion, spelled `one` or `many`.
/// The picks a 0.3 or 0.4 release wrote in that place are still read:
/// `last` (`last:`) as one and `all` (`all:`) as many, and `max`, `min` and `top`, which
/// chose the claim a write succeeded by value, as one, whose write
/// succeeds the newest claim.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Cardinality {
    /// One claim per cell, the newest: a write succeeds it.
    #[default]
    One,
    /// Every claim written: a write adds one.
    Many,
}

impl Serialize for Cardinality {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.name())
    }
}

impl<'de> Deserialize<'de> for Cardinality {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(CardinalityVisitor)
    }
}

/// Reads a cardinality, or the pick an earlier release wrote in its
/// place: a name, or a `top` with the values it ranked (`{"top:": [..]}`).
struct CardinalityVisitor;

impl CardinalityVisitor {
    fn named<E: de::Error>(name: &str) -> Result<Cardinality, E> {
        match name {
            "one" | "last:" | "last" | "max:" | "max" | "min:" | "min" | "top:" | "top" => {
                Ok(Cardinality::One)
            }
            "many" | "all:" | "all" => Ok(Cardinality::Many),
            other => Err(E::unknown_variant(other, &["one", "many"])),
        }
    }
}

impl<'de> de::Visitor<'de> for CardinalityVisitor {
    type Value = Cardinality;

    fn expecting(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str("`one` or `many`")
    }

    fn visit_str<E: de::Error>(self, name: &str) -> Result<Cardinality, E> {
        Self::named(name)
    }

    fn visit_map<A: de::MapAccess<'de>>(self, mut map: A) -> Result<Cardinality, A::Error> {
        let Some(name) = map.next_key::<String>()? else {
            return Err(de::Error::invalid_length(0, &self));
        };
        map.next_value::<de::IgnoredAny>()?;
        let cardinality = Self::named(&name)?;
        if map.next_key::<de::IgnoredAny>()?.is_some() {
            return Err(de::Error::invalid_length(2, &self));
        }
        Ok(cardinality)
    }
}

impl Display for Cardinality {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.write_str(self.name())
    }
}

impl Cardinality {
    /// The cardinality's name as the notation spells it: `one` or `many`.
    pub fn name(&self) -> &'static str {
        match self {
            Cardinality::One => "one",
            Cardinality::Many => "many",
        }
    }

    /// Whether a write under this cardinality succeeds a claim: under
    /// one, it succeeds the claim a read returns, the newest.
    pub fn elects(&self) -> bool {
        matches!(self, Cardinality::One)
    }

    /// Whether `candidate` is the newer of two claims: the greater
    /// standing, then, between claims that stand equal (two values one
    /// revision wrote), the greater hash of the value
    /// ([`Value::tiebreak`]). This is the order a cardinality-one read
    /// elects stored claims by, and what an aggregator falls back to among
    /// equals. Between what is stored and what a rule concludes, and
    /// between two rules, such a read asks where they come from before the
    /// hash; an aggregator does not.
    pub fn newer(candidate: Contender<'_>, incumbent: Contender<'_>) -> bool {
        match candidate.1.cmp(&incumbent.1) {
            Ordering::Greater => true,
            Ordering::Less => false,
            Ordering::Equal => value_beats(candidate.0, incumbent.0),
        }
    }

    /// The values of `claims` in the order an election puts them in, the
    /// newest, which a read under cardinality one returns, last.
    pub fn ordered(mut claims: Vec<(Value, Option<Standing>)>) -> Vec<Value> {
        claims.sort_by(|(one, one_at), (two, two_at)| {
            let (one, two) = ((one, one_at.as_ref()), (two, two_at.as_ref()));
            match (Self::newer(one, two), Self::newer(two, one)) {
                (true, _) => Ordering::Greater,
                (_, true) => Ordering::Less,
                _ => Ordering::Equal,
            }
        });
        claims.into_iter().map(|(value, _)| value).collect()
    }

    /// The claim a write under this cardinality succeeds among
    /// `claims`, by index: the newest, the one a read returns. `None`
    /// over no claims, and under many, whose writes succeed nothing.
    pub fn elect<'a, I>(&self, claims: I) -> Option<usize>
    where
        I: IntoIterator<Item = Contender<'a>>,
    {
        if !self.elects() {
            return None;
        }
        let mut best: Option<(usize, Contender<'a>)> = None;
        for (index, claim) in claims.into_iter().enumerate() {
            best = Some(match best {
                Some(incumbent) if !Self::newer(claim, incumbent.1) => incumbent,
                _ => (index, claim),
            });
        }
        best.map(|(index, _)| index)
    }

    /// What a write of `asserted` under cardinality one, through the number
    /// type `lens` if any, does to a cell holding `claims`, of every kind of
    /// value.
    ///
    /// The write succeeds a claim of its own kind alone ([`Value::stratum`]):
    /// one of another kind stays beside it.
    ///
    /// Through a type it changes nothing where a read through that type
    /// returns `asserted` already: that read elects among the claims the type
    /// sees, so neither a text nor a `300`, which `natural:8` does not see,
    /// stands in the way. Without one the number is read as it is
    /// ([`Value::reads_as`]), and a read of any value may be what shows it, so
    /// the write changes nothing only where no claim of another kind is newer
    /// ([`Settled::Renews`]). Any other write succeeds the newest claim of
    /// its kind, seen or not.
    ///
    /// This is a write alone in its commit, or beside writes of its own kind
    /// alone. One beside a write of another kind is settled with it
    /// ([`stands`](Self::stands)).
    pub fn settle<'a, I>(claims: I, asserted: &Value, lens: Option<ValueDataType>) -> Settled
    where
        I: IntoIterator<Item = Contender<'a>> + Clone,
    {
        match Self::settle_beside(claims.clone(), asserted, lens, true) {
            Settled::Held(held) if lens.is_none() && Self::One.elect(claims) != Some(held) => {
                Settled::Renews(held)
            }
            settled => settled,
        }
    }

    /// Whether what a cell holding `claims` holds of `writes`, those one commit
    /// makes into it, stands as it is.
    ///
    /// The writes of one commit are one question, whatever order they are
    /// named in. A claim is written again only so that a read of any value
    /// shows what the commit wrote. So it stands where the commit writes a
    /// value the cell does not hold, which that read shows, and where the read
    /// shows one of theirs already. Written again it would stand over what
    /// another replica has written since, though its writer changed nothing of
    /// it.
    ///
    /// This is asked of writes of several kinds ([`Written::several`]).
    pub fn stands<'a, I, W>(claims: I, writes: W) -> bool
    where
        I: IntoIterator<Item = Contender<'a>>,
        W: IntoIterator<Item = Written<'a>>,
    {
        let writes: Vec<Written<'a>> = writes.into_iter().collect();
        let retracted = |value: &Value| {
            let mut retractions = writes.iter().filter(|write| write.cardinality.is_none());
            retractions.any(|write| write.value == value)
        };
        let claims = claims.into_iter();
        let left: Vec<Contender<'a>> = claims.filter(|(value, _)| !retracted(value)).collect();
        let mut held = Vec::new();
        for write in &writes {
            match write.cardinality {
                None => continue,
                Some(Cardinality::Many) => return true,
                Some(Cardinality::One) => {}
            }
            let claims = left.iter().copied();
            match Self::settle_beside(claims, write.value, write.lens, true) {
                Settled::Held(index) => held.push(index),
                Settled::Renews(_) | Settled::Succeeds(_) => return true,
            }
        }
        let shown = Self::One.elect(left.iter().copied());
        shown.is_none_or(|shown| held.contains(&shown))
    }

    /// [`settle`](Self::settle) of one of the writes a commit makes to a cell,
    /// of which `stands` tells whether those the cell holds stand as they are
    /// ([`stands`](Self::stands)). One through a type always does.
    pub fn settle_beside<'a, I>(
        claims: I,
        asserted: &Value,
        lens: Option<ValueDataType>,
        stands: bool,
    ) -> Settled
    where
        I: IntoIterator<Item = Contender<'a>> + Clone,
    {
        let again = |index| match stands || lens.is_some() {
            true => Settled::Held(index),
            false => Settled::Renews(index),
        };
        let stratum = asserted.stratum();
        let newest_of = |kept: &dyn Fn(&Value) -> bool| {
            let claims = claims.clone().into_iter().enumerate();
            claims
                .filter(|(_, (value, _))| kept(value))
                .reduce(|best, claim| match Self::newer(claim.1, best.1) {
                    true => claim,
                    false => best,
                })
        };
        let Some((newest, claim)) = newest_of(&|value| value.stratum() == stratum) else {
            return Settled::Succeeds(None);
        };
        if claim.0.reads_through(asserted, lens) {
            return again(newest);
        }
        if let Some(lens) = lens {
            let sees = |value: &Value| value.clone().viewed_as(lens).is_some();
            if !sees(claim.0)
                && let Some((index, (value, _))) =
                    newest_of(&|value| value.stratum() == stratum && sees(value))
                && value.reads_through(asserted, Some(lens))
            {
                return again(index);
            }
        }
        Settled::Succeeds(Some(newest))
    }
}

/// One write of a cell, as [`Cardinality::stands`] asks for those a commit
/// makes there.
#[derive(Debug, Clone, Copy)]
pub struct Written<'a> {
    /// The value asserted or retracted.
    pub value: &'a Value,
    /// The cardinality it is asserted under. `None` of a retraction.
    pub cardinality: Option<Cardinality>,
    /// The number type it is written through, if any.
    pub lens: Option<ValueDataType>,
}

impl<'a> Written<'a> {
    /// Whether `writes`, those one commit makes to a cell, are of several
    /// kinds of value ([`Value::stratum`]), which stand beside each other: they
    /// are weighed together ([`Cardinality::stands`]). Those of one kind
    /// replace one another in the order they are written, so each is weighed
    /// alone, over what those before it left.
    pub fn several(writes: impl IntoIterator<Item = Self>) -> bool {
        let mut kinds = writes.into_iter().map(|write| write.value.stratum());
        let first = kinds.next();
        kinds.any(|kind| Some(kind) != first)
    }
}

impl<'a> From<&'a Change> for Written<'a> {
    fn from(change: &'a Change) -> Self {
        Self {
            value: change.value(),
            cardinality: change.cardinality(),
            lens: change.lens(),
        }
    }
}

impl<'a> From<&'a Instruction> for Written<'a> {
    fn from(instruction: &'a Instruction) -> Self {
        Self {
            value: &instruction.fact().is,
            cardinality: match instruction {
                Instruction::Assert(_, cardinality) => Some(*cardinality),
                Instruction::AssertThrough(..) => Some(Cardinality::One),
                Instruction::Retract(_) => None,
            },
            lens: instruction.lens(),
        }
    }
}

/// What a write under cardinality one does to its cell, told by
/// [`Cardinality::settle`]. Claims are told by index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Settled {
    /// Nothing: this claim already reads as the value written.
    Held(usize),
    /// It asserts this claim again, which reads as the value written: a newer
    /// one of another kind of value stands over it, and stays beside it, or
    /// the commit writes another value into the cell. Written through a type
    /// the claim is asserted as it is stored, so no digit of it is lost.
    Renews(usize),
    /// It succeeds this claim, the newest of its kind, or none in an empty cell.
    Succeeds(Option<usize>),
}

/// The standing of a candidate: the deepest revision version the claim
/// behind it carries, as the edition and the hash of that version, and
/// how far past that claim the candidate stands. A value a rule derived
/// stands at the newest claim that contributed to it. Ordered as an
/// election orders candidates: a versioned claim beats an unversioned
/// one, a deeper version a shallower, then a successor beats what it
/// succeeds, then the value drawn from the newer claim the other.
// How a version is held is this module's own; the rest of a standing is
// plain data.
#[allow(clippy::partial_pub_fields)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Standing {
    /// The deepest revision version the claim carries, or [`UNVERSIONED`]
    /// for a claim no revision carries yet.
    version: Landed,
    /// How many rewrites stand between the claim and this candidate:
    /// zero for the claim itself, one for the conclusion of a rule
    /// whose body read the claim and derived another value for its
    /// cell, and one more for each conclusion that rewrites that one in
    /// turn. Rewrites that read each other back, a cycle, share one
    /// rank, so they stand as concurrent candidates. A derived
    /// successor stands strictly after what it succeeds, as a written
    /// one does, and before every claim of a newer version.
    pub succession: u32,
    /// Where the claim a derived value was drawn from stands, when a newer
    /// one contributed beside it, and so says when the value stands. It
    /// tells apart two values one rule derives beside the same newer claim.
    /// `None` where it is the version and the succession above.
    drawn: Option<Arc<Drawn>>,
}

/// A version as a standing orders it: its edition plus two, and its hash. A
/// standing is kept for every row a scan reads, and an edition leaves no
/// number for a claim of no version, or for no standing at all, which would
/// each take a word more. The last three editions there are share a number,
/// and are ordered by the hash.
type Landed = (NonZeroU64, [u8; 32]);

/// What a claim of no version carries: below every version.
const UNVERSIONED: Landed = (NonZeroU64::MIN, [0; 32]);

/// The version and the succession of the claim a value was drawn from.
type Drawn = (Landed, u32);

impl Standing {
    /// The standing of a claim: at `version`, succeeded by nothing.
    pub fn new(version: Option<(Edition, [u8; 32])>) -> Self {
        let landed = |(edition, hash): (Edition, _)| {
            let past = UNVERSIONED.0.saturating_add(1);
            (past.saturating_add(edition.value()), hash)
        };
        Standing {
            version: version.map_or(UNVERSIONED, landed),
            succession: 0,
            drawn: None,
        }
    }

    /// Whether the claim carries a version: a commit has landed it.
    pub fn is_versioned(&self) -> bool {
        self.version != UNVERSIONED
    }

    /// The standing of a value drawn from a claim standing as this one, that
    /// `newest`, the newest claim beside it, contributed to as well: as new
    /// as `newest`, and between two such values the one whose own claim is
    /// the newer.
    pub fn beside(&self, newest: &Standing) -> Self {
        let mut standing = newest.clone();
        standing.draw(self.drawn());
        standing
    }

    /// Whether the value was drawn from another claim than the newest that
    /// contributed to it. Where none was, the newest of several standings is
    /// all of them [raised](Self::raise) together.
    #[inline]
    pub fn is_drawn_apart(&self) -> bool {
        self.drawn.is_some()
    }

    /// The standing of a value computed beside this claim, drawn from none
    /// of its own: as new as it, and no more.
    pub fn computed(mut self) -> Self {
        self.drawn = None;
        self
    }

    /// Whether the claim this value was drawn from is newer than the one
    /// `other` was.
    #[inline]
    pub fn is_drawn_later(&self, other: &Standing) -> bool {
        self.drawn() > other.drawn()
    }

    /// Whether this standing says more than `held`: it is newer, or its
    /// value was drawn from a newer claim. What [`raise`](Self::raise) would
    /// move.
    pub fn raises(&self, held: &Standing) -> bool {
        self > held || self.is_drawn_later(held)
    }

    /// Stand as the newer of this standing and `other`, two of one value,
    /// drawn from the newer of the two claims they were drawn from. The two
    /// are raised apart, so what a value stands as does not depend on the
    /// order its derivations are met in.
    pub fn raise(&mut self, other: &Standing) {
        let drawn = (self.drawn.is_some() || other.drawn.is_some())
            .then(|| self.drawn().max(other.drawn()));
        let newer = *self < *other;
        match drawn {
            None if newer => *self = other.clone(),
            None => {}
            Some((version, succession)) => {
                let drawn = (*version, succession);
                if newer {
                    *self = other.clone();
                }
                self.draw((&drawn.0, drawn.1));
            }
        }
    }

    /// Where the claim the value was drawn from stands.
    fn drawn(&self) -> (&Landed, u32) {
        match &self.drawn {
            Some(drawn) => (&drawn.0, drawn.1),
            None => (&self.version, self.succession),
        }
    }

    /// Say the value was drawn from the claim at `drawn`.
    fn draw(&mut self, drawn: (&Landed, u32)) {
        self.drawn =
            (drawn != (&self.version, self.succession)).then(|| Arc::new((*drawn.0, drawn.1)));
    }
}

impl Ord for Standing {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        self.version
            .cmp(&other.version)
            .then_with(|| self.succession.cmp(&other.succession))
            .then_with(|| match (&self.drawn, &other.drawn) {
                (None, None) => Ordering::Equal,
                _ => self.drawn().cmp(&other.drawn()),
            })
    }
}

impl PartialOrd for Standing {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// A claim as an election sees it: its value and its standing, the
/// latter absent for a candidate no fact stands behind.
pub type Contender<'a> = (&'a Value, Option<&'a Standing>);

/// Whether `candidate` wins a tie `incumbent` stands equal in: the
/// greater [`Value::tiebreak`], the hash of the value, not the value
/// itself, so the outcome favours no value over another. Two values hash
/// alike only when they are one number in two representations (the
/// natural `5` and the float `5.0`, or the two zeros), and then the
/// narrowest type wins, as a read of the band yields: the natural over
/// the integer over the float, and `0.0` over `-0.0`. Equal values never
/// beat each other.
pub(crate) fn value_beats(candidate: &Value, incumbent: &Value) -> bool {
    match candidate.tiebreak().cmp(&incumbent.tiebreak()) {
        Ordering::Greater => true,
        Ordering::Less => false,
        Ordering::Equal => candidate.narrower(incumbent),
    }
}

/// The write side of the triple store.
///
/// Implementors accumulate fact changes (associations and dissociations)
/// that can later be committed atomically.
pub trait Update {
    /// Assert that the `attribute` of `entity` is `value`, under the
    /// attribute's `cardinality`. Under [`Cardinality::Many`] the value
    /// is appended beside the cell's claims. Under [`Cardinality::One`]
    /// the cell's newest live claim is retracted when the batch
    /// commits, and every other claim of the cell stays. A batch holds
    /// one write of a cell under [`Cardinality::One`]: a later one
    /// succeeds the earlier and takes its place.
    fn associate(&mut self, the: Relation, of: Entity, is: Value, cardinality: Cardinality);

    /// [`associate`](Self::associate), through `lens`, the type the
    /// attribute declares. Under [`Cardinality::One`] a number is written
    /// only where the cell, read through a number type, does not read as it
    /// already ([`Change::AssertThrough`]). A type of anything else, and
    /// [`Cardinality::Many`], make it an [`associate`](Self::associate), as
    /// does a target that keeps no types.
    fn associate_through(
        &mut self,
        the: Relation,
        of: Entity,
        is: Value,
        cardinality: Cardinality,
        lens: Option<ValueDataType>,
    ) {
        let _ = lens;
        self.associate(the, of, is, cardinality);
    }

    /// Retract that the `attribute` of `entity` is `value`.
    fn dissociate(&mut self, the: Relation, of: Entity, is: Value);

    /// [`dissociate`](Self::dissociate), as the attribute's own read
    /// returns the value, by its `cardinality` and `lens`, the type it
    /// declares ([`Change::RetractThrough`]): under [`Cardinality::One`] the
    /// newest claim goes where it reads as the value, and no older one does;
    /// under [`Cardinality::Many`] every claim that reads as it goes. A
    /// target that keeps neither makes it a [`dissociate`](Self::dissociate).
    fn dissociate_through(
        &mut self,
        the: Relation,
        of: Entity,
        is: Value,
        cardinality: Cardinality,
        lens: Option<ValueDataType>,
    ) {
        let _ = (cardinality, lens);
        self.dissociate(the, of, is);
    }

    /// [`associate`](Self::associate), into `layer`: a write whose
    /// descriptor names the layer it lands in (`in:`), where a plain
    /// write lands in the primary. A batch keeps such writes apart, by
    /// layer, for the commit to route (see [`Changes::take_shares`]).
    fn associate_in(
        &mut self,
        layer: Entity,
        the: Relation,
        of: Entity,
        is: Value,
        cardinality: Cardinality,
    );

    /// [`associate_through`](Self::associate_through), into `layer`.
    fn associate_through_in(
        &mut self,
        layer: Entity,
        the: Relation,
        of: Entity,
        is: Value,
        cardinality: Cardinality,
        lens: Option<ValueDataType>,
    ) {
        let _ = lens;
        self.associate_in(layer, the, of, is, cardinality);
    }

    /// [`dissociate`](Self::dissociate), from `layer`.
    fn dissociate_in(&mut self, layer: Entity, the: Relation, of: Entity, is: Value);

    /// [`dissociate_through`](Self::dissociate_through), from `layer`.
    fn dissociate_through_in(
        &mut self,
        layer: Entity,
        the: Relation,
        of: Entity,
        is: Value,
        cardinality: Cardinality,
        lens: Option<ValueDataType>,
    ) {
        let _ = (cardinality, lens);
        self.dissociate_in(layer, the, of, is);
    }

    /// [`associate`](Self::associate), as the engine's own write: what
    /// the engine stores of the machinery it keeps under `dialog.` (a
    /// rule's storage, a concept's marker, a layer's declaration or
    /// pointer), which only a statement the engine defines writes. A
    /// [`Changes`] batch keeps such a cell apart from the application's
    /// writes, and a commit writes it under
    /// [`WriteScope::Machinery`](crate::tree::WriteScope::Machinery)
    /// (see [`Changes::take_machinery`]); a cell the application also
    /// writes in the batch is the application's, and refused where its
    /// attribute is reserved. A target that keeps no such distinction
    /// takes it as an ordinary write.
    fn record(&mut self, the: Relation, of: Entity, is: Value, cardinality: Cardinality) {
        self.associate(the, of, is, cardinality);
    }

    /// [`dissociate`](Self::dissociate), as the engine's own write (see
    /// [`record`](Self::record)).
    fn unrecord(&mut self, the: Relation, of: Entity, is: Value) {
        self.dissociate(the, of, is);
    }

    /// [`record`](Self::record), into `layer`.
    fn record_in(
        &mut self,
        layer: Entity,
        the: Relation,
        of: Entity,
        is: Value,
        cardinality: Cardinality,
    ) {
        self.associate_in(layer, the, of, is, cardinality);
    }

    /// [`unrecord`](Self::unrecord), from `layer`.
    fn unrecord_in(&mut self, layer: Entity, the: Relation, of: Entity, is: Value) {
        self.dissociate_in(layer, the, of, is);
    }

    /// Store `asset` when this batch commits.
    ///
    /// The commit writes the asset's bytes through the blob store and
    /// records `asset:<hash> dialog.asset/size <size>` in the same revision
    /// as the batch's facts, so facts may point at [`Asset::entity`] in the
    /// same batch. Staging the same asset twice stages it once.
    fn import(&mut self, asset: Asset);

    /// Drop this line's reference to `asset` when this batch commits: the
    /// commit retracts its `dialog.asset/size` fact, leaving its bytes to be
    /// collected. The later of an import and a discard of the same asset in
    /// one batch wins.
    ///
    /// A discard is keyed on the asset's hash alone: the commit retracts the
    /// size the line records for that hash, whatever size `asset` names, and
    /// changes nothing when the line records none.
    fn discard(&mut self, asset: Asset);
}

/// A domain-level write operation that can be asserted or retracted.
///
/// Types like concept structs and attribute expressions implement this
/// trait. Asserting a statement adds facts; retracting removes them.
pub trait Statement: Sized {
    /// Assert this statement into an update target.
    fn assert(self, update: &mut impl Update);

    /// Retract this statement from an update target.
    fn retract(self, update: &mut impl Update);

    /// This statement written into `layer`: every fact it writes lands
    /// there, where it would land in the primary. A statement whose own
    /// descriptors name a layer keeps it; only the facts bound for the
    /// primary move.
    fn at(self, layer: Entity) -> At<Self> {
        At {
            statement: self,
            layer,
        }
    }
}

/// A [`Statement`] written into one layer. See [`Statement::at`].
#[derive(Debug, Clone)]
pub struct At<S> {
    statement: S,
    layer: Entity,
}

impl<S: Statement> Statement for At<S> {
    fn assert(self, update: &mut impl Update) {
        let mut changes = Changes::new();
        self.statement.assert(&mut changes);
        changes.into_layer(self.layer).assert(update);
    }

    fn retract(self, update: &mut impl Update) {
        let mut changes = Changes::new();
        self.statement.retract(&mut changes);
        changes.into_layer(self.layer).assert(update);
    }
}

/// The facts of a [`Changes`] batch, by entity and attribute.
type Facts = HashMap<Entity, HashMap<Relation, Vec<Change>>>;

/// A change a batch makes to the assets its line stores.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AssetChange {
    /// Store the asset. See [`Update::import`].
    Import(Asset),
    /// Drop the line's reference to the asset. See [`Update::discard`].
    Discard(Asset),
}

impl AssetChange {
    /// The asset this change concerns.
    pub fn asset(&self) -> &Asset {
        match self {
            AssetChange::Import(asset) | AssetChange::Discard(asset) => asset,
        }
    }
}

/// A batch of pending writes: fact changes organized by entity and
/// attribute, plus the changes the batch makes to the assets its line
/// stores (see [`Update::import`] and [`Update::discard`]).
///
/// Serializes as the fact nesting alone when no asset changes, so such a
/// batch keeps the shape every earlier reader understands, and as
/// `{ facts, assets }` otherwise. Either shape round-trips through any serde
/// format without losing retractions, cardinality-one replacements, or
/// asset bytes.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct Changes {
    facts: Facts,
    assets: BTreeMap<Blake3Hash, AssetChange>,
    /// The writes whose descriptor names a layer (`in:`), by layer. A
    /// write with no layer named is in `facts`, bound for the primary.
    layers: BTreeMap<Entity, Facts>,
    /// The cells the engine wrote and nothing else did
    /// ([`Update::record`]), each by the layer it is written into (none
    /// for the primary), its entity and its attribute. A cell is the
    /// engine's only while every write of it in the batch is: an
    /// application's write of it makes it the application's. Never
    /// serialized: a batch read back is the application's, all of it.
    engine: Marks,
}

/// The cells of a [`Changes`] batch the engine alone wrote: by entity and
/// attribute, for the primary and for each layer, so a cell is looked up
/// by reference and nothing is cloned but what a new mark holds.
///
/// Keyed by `hashbrown`'s default hasher, seeded per process: a lookup
/// per cell of every batch the engine writes into, where the standard
/// hasher cost a rule's install 2% more to commit.
#[derive(Debug, Default, Clone, PartialEq)]
struct Marks {
    primary: FastMap<Entity, FastSet<Relation>>,
    layers: BTreeMap<Entity, FastMap<Entity, FastSet<Relation>>>,
}

impl Marks {
    fn is_empty(&self) -> bool {
        self.primary.is_empty() && self.layers.is_empty()
    }

    fn contains(&self, layer: Option<&Entity>, of: &Entity, the: &Relation) -> bool {
        if self.is_empty() {
            return false;
        }
        match layer {
            None => Some(&self.primary),
            Some(layer) => self.layers.get(layer),
        }
        .and_then(|cells| cells.get(of))
        .is_some_and(|attributes| attributes.contains(the))
    }

    fn insert(&mut self, layer: Option<&Entity>, of: &Entity, the: &Relation) {
        let cells = match layer {
            None => &mut self.primary,
            Some(layer) => self.layers.entry(layer.clone()).or_default(),
        };
        match cells.get_mut(of) {
            Some(attributes) => {
                if !attributes.contains(the) {
                    attributes.insert(the.clone());
                }
            }
            None => {
                cells.insert(of.clone(), FastSet::from_iter([the.clone()]));
            }
        }
    }

    fn remove(&mut self, layer: Option<&Entity>, of: &Entity, the: &Relation) -> bool {
        if self.is_empty() {
            return false;
        }
        let cells = match layer {
            None => &mut self.primary,
            Some(layer) => match self.layers.get_mut(layer) {
                Some(cells) => cells,
                None => return false,
            },
        };
        let Some(attributes) = cells.get_mut(of) else {
            return false;
        };
        let removed = attributes.remove(the);
        if attributes.is_empty() {
            cells.remove(of);
        }
        if let Some(layer) = layer
            && self.layers.get(layer).is_some_and(FastMap::is_empty)
        {
            self.layers.remove(layer);
        }
        removed
    }
}

/// An [`Update`] that takes every write as an ordinary one, the engine's
/// ([`Update::record`]) included: for a batch laid over a read, which is
/// never committed, so nothing in it is kept apart as the engine's and
/// it pays nothing for marking.
pub struct Overlaid<'a, U>(pub &'a mut U);

impl<U: Update> Update for Overlaid<'_, U> {
    fn associate(&mut self, the: Relation, of: Entity, is: Value, cardinality: Cardinality) {
        self.0.associate(the, of, is, cardinality);
    }

    fn associate_through(
        &mut self,
        the: Relation,
        of: Entity,
        is: Value,
        cardinality: Cardinality,
        lens: Option<ValueDataType>,
    ) {
        self.0.associate_through(the, of, is, cardinality, lens);
    }

    fn dissociate(&mut self, the: Relation, of: Entity, is: Value) {
        self.0.dissociate(the, of, is);
    }

    fn dissociate_through(
        &mut self,
        the: Relation,
        of: Entity,
        is: Value,
        cardinality: Cardinality,
        lens: Option<ValueDataType>,
    ) {
        self.0.dissociate_through(the, of, is, cardinality, lens);
    }

    fn associate_in(
        &mut self,
        layer: Entity,
        the: Relation,
        of: Entity,
        is: Value,
        cardinality: Cardinality,
    ) {
        self.0.associate_in(layer, the, of, is, cardinality);
    }

    fn associate_through_in(
        &mut self,
        layer: Entity,
        the: Relation,
        of: Entity,
        is: Value,
        cardinality: Cardinality,
        lens: Option<ValueDataType>,
    ) {
        self.0
            .associate_through_in(layer, the, of, is, cardinality, lens);
    }

    fn dissociate_in(&mut self, layer: Entity, the: Relation, of: Entity, is: Value) {
        self.0.dissociate_in(layer, the, of, is);
    }

    fn dissociate_through_in(
        &mut self,
        layer: Entity,
        the: Relation,
        of: Entity,
        is: Value,
        cardinality: Cardinality,
        lens: Option<ValueDataType>,
    ) {
        self.0
            .dissociate_through_in(layer, the, of, is, cardinality, lens);
    }

    fn import(&mut self, asset: Asset) {
        self.0.import(asset);
    }

    fn discard(&mut self, asset: Asset) {
        self.0.discard(asset);
    }
}

/// [`ChangesWithAssets`] borrowed from a batch, for encoding without
/// copying its facts or any asset's bytes.
#[derive(Serialize)]
struct ChangesWithAssetsRef<'a> {
    facts: &'a Facts,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    assets: Vec<&'a AssetChange>,
    #[serde(rename = "in", skip_serializing_if = "BTreeMap::is_empty")]
    layers: &'a BTreeMap<Entity, Facts>,
}

/// The serialized shape of a [`Changes`] batch that changes no asset.
#[derive(Serialize)]
#[serde(transparent)]
struct FactsOnly<'a>(&'a Facts);

impl Serialize for Changes {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        if self.assets.is_empty() && self.layers.is_empty() {
            FactsOnly(&self.facts).serialize(serializer)
        } else {
            ChangesWithAssetsRef {
                facts: &self.facts,
                assets: self.assets.values().collect(),
                layers: &self.layers,
            }
            .serialize(serializer)
        }
    }
}

impl<'de> Deserialize<'de> for Changes {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_map(ChangesVisitor)
    }
}

/// Reads either shape of a [`Changes`] batch from its first key: `facts`,
/// `assets` or `in` begin the shape that changes assets or writes into
/// layers, and an entity begins the fact nesting alone. Neither of those keys is an entity. Reading the
/// map in place, not through an untagged enum, keeps every value's
/// encoding in the format's own hands; an untagged enum buffers it, and
/// the buffer cannot hold a 128-bit integer.
struct ChangesVisitor;

impl<'de> de::Visitor<'de> for ChangesVisitor {
    type Value = Changes;

    fn expecting(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str("a batch of changes")
    }

    fn visit_map<A: de::MapAccess<'de>>(self, mut map: A) -> Result<Changes, A::Error> {
        let mut changes = Changes::default();
        let Some(first) = map.next_key::<String>()? else {
            return Ok(changes);
        };
        if first == "facts" || first == "assets" || first == "in" {
            let mut key = Some(first);
            while let Some(name) = key {
                match name.as_str() {
                    "facts" => changes.facts = map.next_value()?,
                    "assets" => {
                        for change in map.next_value::<Vec<AssetChange>>()? {
                            changes.change_asset(change);
                        }
                    }
                    "in" => changes.layers = map.next_value()?,
                    other => {
                        return Err(de::Error::unknown_field(other, &["facts", "assets", "in"]));
                    }
                }
                key = map.next_key()?;
            }
        } else {
            let entity = Entity::try_from(first).map_err(de::Error::custom)?;
            changes.facts.insert(entity, map.next_value()?);
            while let Some((entity, relations)) = map.next_entry()? {
                changes.facts.insert(entity, relations);
            }
        }
        Ok(changes)
    }
}

impl Changes {
    /// Create an empty changeset.
    pub fn new() -> Self {
        Self::default()
    }

    /// Assert a claim.
    pub fn assert<C: Statement>(&mut self, claim: C) -> &mut Self {
        claim.assert(self);
        self
    }

    /// Retract a claim.
    pub fn retract<C: Statement>(&mut self, claim: C) -> &mut Self {
        claim.retract(self);
        self
    }

    /// Whether the batch records no fact changes and changes no asset.
    pub fn is_empty(&self) -> bool {
        self.facts.is_empty() && self.assets.is_empty() && self.layers.is_empty()
    }

    /// Whether the batch writes into any layer (`in:`).
    pub fn has_shares(&self) -> bool {
        !self.layers.is_empty()
    }

    /// Take the writes into layers out of the batch, each layer's as a
    /// batch of its own with no layer named, in layer order. What stays
    /// is bound for the primary. The commit routes each share to its
    /// layer.
    pub fn take_shares(&mut self) -> Vec<(Entity, Changes)> {
        let mut marks = take(&mut self.engine.layers);
        take(&mut self.layers)
            .into_iter()
            .map(|(layer, facts)| {
                let engine = Marks {
                    primary: marks.remove(&layer).unwrap_or_default(),
                    layers: BTreeMap::new(),
                };
                (
                    layer,
                    Changes {
                        facts,
                        assets: BTreeMap::new(),
                        layers: BTreeMap::new(),
                        engine,
                    },
                )
            })
            .collect()
    }

    /// Take the cells bound for the primary that the engine alone wrote
    /// ([`Update::record`]) out of the batch, as a batch of their own:
    /// what a commit writes under
    /// [`WriteScope::Machinery`](crate::tree::WriteScope::Machinery),
    /// beside the application's writes, which stay. Writes into layers
    /// are taken with [`take_shares`](Self::take_shares), each share's
    /// own engine cells with it.
    pub fn take_machinery(&mut self) -> Changes {
        let mut taken = Changes::new();
        for (of, attributes) in take(&mut self.engine.primary) {
            for the in attributes {
                let Some(cells) = self.facts.get_mut(&of) else {
                    continue;
                };
                let Some(cell) = cells.remove(&the) else {
                    continue;
                };
                if cells.is_empty() {
                    self.facts.remove(&of);
                }
                taken.facts.entry(of.clone()).or_default().insert(the, cell);
            }
        }
        taken
    }

    /// Whether the engine alone wrote the cell `the` of `of`, bound for
    /// `layer` (none for the primary): see [`Update::record`].
    pub fn records(&self, layer: Option<&Entity>, the: &Relation, of: &Entity) -> bool {
        self.engine.contains(layer, of, the)
    }

    /// The attribute of the first cell bound for the primary that the
    /// application wrote under a name it may not write
    /// ([`is_reserved`](crate::tree::is_reserved)): what a commit refuses
    /// before it writes a batch holding cells the engine alone wrote in
    /// one pass, under [`WriteScope::Machinery`](crate::tree::WriteScope::Machinery),
    /// rather than in two.
    pub fn reserved_application_write(&self) -> Option<&Relation> {
        self.facts.iter().find_map(|(of, attributes)| {
            attributes
                .keys()
                .find(|the| is_reserved(the.as_str()) && !self.records(None, the, of))
        })
    }

    /// Whether the engine alone wrote any cell of this batch (see
    /// [`Update::record`]): a batch of the application's writes alone
    /// answers at once, and its readers look no further.
    pub fn has_recorded(&self) -> bool {
        !self.engine.is_empty()
    }

    /// Mark the cell `the` of `of`, bound for `layer` (none for the
    /// primary), as one the engine alone wrote, as
    /// [`Update::record`] does: for a store that keeps a batch's writes
    /// in a form of its own and hands them back as a batch, before it
    /// puts the cell's writes back ([`put_cell`](Self::put_cell)).
    pub fn mark_recorded(&mut self, layer: Option<&Entity>, the: &Relation, of: &Entity) {
        if !is_engine_written(the.as_str()) {
            return;
        }
        let held = match layer {
            None => Some(&self.facts),
            Some(layer) => self.layers.get(layer),
        }
        .and_then(|facts| facts.get(of))
        .is_some_and(|attributes| attributes.contains_key(the));
        if !held {
            self.engine.insert(layer, of, the);
        }
    }

    /// Mark the cell an engine write lands in as the engine's, when
    /// nothing else has written it in this batch.
    fn engine_write(&mut self, layer: Option<&Entity>, the: &Relation, of: &Entity) {
        // Only a name the engine writes through a statement is marked:
        // any other is the application's (see `is_engine_written`).
        if !is_engine_written(the.as_str()) {
            self.application_write(layer, the, of);
            return;
        }
        let written = match layer {
            None => Some(&self.facts),
            Some(layer) => self.layers.get(layer),
        }
        .and_then(|facts| facts.get(of))
        .is_some_and(|attributes| attributes.contains_key(the));
        if !written {
            self.engine.insert(layer, of, the);
        }
    }

    /// The cell an application write lands in is the application's.
    fn application_write(&mut self, layer: Option<&Entity>, the: &Relation, of: &Entity) {
        self.engine.remove(layer, of, the);
    }

    /// This batch with every write bound for the primary moved into
    /// `layer`; the writes already into layers, and the asset changes,
    /// stay as they are.
    pub fn into_layer(mut self, layer: Entity) -> Self {
        let facts = take(&mut self.facts);
        if facts.is_empty() {
            return self;
        }
        // A cell stays the engine's in the layer only where the layer's
        // own cell is too, or the layer has none.
        let primary = take(&mut self.engine.primary);
        for (of, attributes) in &primary {
            for the in attributes {
                let held = self
                    .layers
                    .get(&layer)
                    .and_then(|facts| facts.get(of))
                    .is_some_and(|cells| cells.contains_key(the));
                if !held || self.engine.contains(Some(&layer), of, the) {
                    self.engine.insert(Some(&layer), of, the);
                }
            }
        }
        // An application's cell moved onto one the engine wrote in the
        // layer makes that cell the application's.
        if !self.engine.is_empty() {
            for (of, attributes) in &facts {
                for the in attributes.keys() {
                    if !primary.get(of).is_some_and(|marked| marked.contains(the)) {
                        self.engine.remove(Some(&layer), of, the);
                    }
                }
            }
        }
        let share = self.layers.entry(layer).or_default();
        for (entity, attributes) in facts {
            for (attribute, changes) in attributes {
                share
                    .entry(entity.clone())
                    .or_default()
                    .entry(attribute)
                    .or_default()
                    .extend(changes);
            }
        }
        self
    }

    /// Borrowing iterator over every write into a layer, as `(layer,
    /// entity, attribute, change)`. [`iter`](Self::iter) walks the
    /// writes bound for the primary.
    pub fn iter_in(&self) -> impl Iterator<Item = (&Entity, &Entity, &Relation, &Change)> {
        self.layers.iter().flat_map(|(layer, facts)| {
            facts.iter().flat_map(move |(entity, attrs)| {
                attrs.iter().flat_map(move |(attribute, changes)| {
                    changes
                        .iter()
                        .map(move |change| (layer, entity, attribute, change))
                })
            })
        })
    }

    /// The writes of the cell of `the` and `of`, in the order they were made:
    /// in `layer`, or, where none is named, bound for the primary.
    pub fn cell(&self, layer: Option<&Entity>, the: &Relation, of: &Entity) -> &[Change] {
        let facts = match layer {
            Some(layer) => self.layers.get(layer),
            None => Some(&self.facts),
        };
        facts
            .and_then(|facts| facts.get(of)?.get(the))
            .map_or(&[], Vec::as_slice)
    }

    /// Drop the writes of the cell of `the` and `of` that `keep` refuses, in
    /// `layer`, or, where none is named, bound for the primary.
    pub fn retain_cell(
        &mut self,
        layer: Option<&Entity>,
        the: &Relation,
        of: &Entity,
        keep: impl FnMut(&Change) -> bool,
    ) {
        let facts = match layer {
            Some(layer) => self.layers.get_mut(layer),
            None => Some(&mut self.facts),
        };
        let Some(facts) = facts else { return };
        let Some(attributes) = facts.get_mut(of) else {
            return;
        };
        let Some(cell) = attributes.get_mut(the) else {
            return;
        };
        cell.retain(keep);
        if cell.is_empty() {
            attributes.remove(the);
        }
        if attributes.is_empty() {
            facts.remove(of);
        }
        self.layers.retain(|_, facts| !facts.is_empty());
    }

    /// Whether the batch changes any asset.
    ///
    /// Only a transaction's commit stores assets. A target that holds facts
    /// alone checks this before taking the batch's
    /// [`into_instructions`](Self::into_instructions), which leaves the
    /// asset changes out, and refuses the batch rather than drop them.
    pub fn has_assets(&self) -> bool {
        !self.assets.is_empty()
    }

    /// The asset changes this batch makes, in hash order.
    pub fn assets(&self) -> impl Iterator<Item = &AssetChange> {
        self.assets.values()
    }

    /// The assets this batch stores, in hash order.
    pub fn imports(&self) -> impl Iterator<Item = &Asset> {
        self.assets.values().filter_map(|change| match change {
            AssetChange::Import(asset) => Some(asset),
            AssetChange::Discard(_) => None,
        })
    }

    /// The assets this batch drops, in hash order.
    pub fn discards(&self) -> impl Iterator<Item = &Asset> {
        self.assets.values().filter_map(|change| match change {
            AssetChange::Discard(asset) => Some(asset),
            AssetChange::Import(_) => None,
        })
    }

    /// Remove and return this batch's asset changes, in hash order, leaving
    /// its fact changes in place. The commit path drains them this way
    /// before turning the facts into instructions.
    pub fn take_assets(&mut self) -> Vec<AssetChange> {
        take(&mut self.assets).into_values().collect()
    }

    /// Record `change`, the later change to an asset winning, except that an
    /// import naming stored bytes never displaces an import carrying them.
    fn change_asset(&mut self, change: AssetChange) {
        let hash = *change.asset().hash();
        if let (AssetChange::Import(incoming), Some(AssetChange::Import(held))) =
            (&change, self.assets.get(&hash))
            && incoming.content().is_none()
            && held.content().is_some()
        {
            return;
        }
        self.assets.insert(hash, change);
    }

    /// Convert to an instruction stream, the form a commit applies. An
    /// assertion under cardinality one commits as the instruction of
    /// the same shape: the tree elects among the cell's stored claims.
    /// A relation some rule derives has derived candidates the tree
    /// cannot see, so a transaction settles those writes against its
    /// view before it commits.
    pub fn into_stream(self) -> ChangeStream {
        ChangeStream::from(self)
    }

    /// Drop every change recorded for entities that fail `keep`,
    /// asserts and retracts alike. Returns `true` when anything was
    /// removed. Unlike [`retract`](Self::retract), which records a
    /// tombstone alongside the prior changes, this removes the
    /// entity's entries from the batch outright — the primitive a
    /// session overlay needs to garbage-collect per-client facts
    /// without growing.
    pub fn retain_entities<F: FnMut(&Entity) -> bool>(&mut self, mut keep: F) -> bool {
        let before = self.facts.len() + self.layers.values().map(HashMap::len).sum::<usize>();
        self.facts.retain(|entity, _| keep(entity));
        for facts in self.layers.values_mut() {
            facts.retain(|entity, _| keep(entity));
        }
        self.layers.retain(|_, facts| !facts.is_empty());
        let after = self.facts.len() + self.layers.values().map(HashMap::len).sum::<usize>();
        after != before
    }

    /// Apply every change in `other` after the ones already recorded, with
    /// the same semantics as recording them here directly: a replacement
    /// still supersedes earlier changes to its `(entity, attribute)`, and
    /// `other`'s asset changes follow this batch's.
    pub fn merge(&mut self, other: Changes) {
        other.assert(self);
    }

    /// [`merge`](Self::merge) `other`, noting in `undo` what it replaced,
    /// so [`undo`](Self::undo) puts this batch back as it was before. A
    /// caller that may have to start again from a batch it keeps merging
    /// into notes each merge instead of copying the batch up front: a
    /// merge notes the cells and assets it touches, a copy takes every
    /// cell.
    pub fn merge_noting(&mut self, other: Changes, undo: &mut Undo) {
        for change in other.assets.into_values() {
            let hash = *change.asset().hash();
            undo.assets.push((hash, self.assets.get(&hash).cloned()));
            self.change_asset(change);
        }
        // Each merge notes its cells in a list of its own, sized up front
        // to the cells it touches, so the notes are never copied as they
        // grow, however many merges a caller notes.
        let count = |facts: &Facts| facts.values().map(HashMap::len).sum::<usize>();
        let cells = count(&other.facts) + other.layers.values().map(count).sum::<usize>();
        if cells == 0 {
            return;
        }
        let mut noted = Vec::with_capacity(cells);
        merge_cells(&mut self.facts, other.facts, None, &mut noted);
        for (layer, facts) in other.layers {
            if facts.is_empty() {
                continue;
            }
            let into = self.layers.entry(layer.clone()).or_default();
            merge_cells(into, facts, Some(&layer), &mut noted);
        }
        // Each cell the merge touched is the engine's after it when it
        // was before (or did not exist) and `other` holds it as the
        // engine's; what it was is noted beside what it held.
        if !self.engine.is_empty() || !other.engine.is_empty() {
            for (layer, entity, attribute, before, was) in &mut noted {
                let layer = layer.as_ref();
                *was = self.engine.contains(layer, entity, attribute);
                let engine =
                    other.engine.contains(layer, entity, attribute) && (before.is_none() || *was);
                if engine {
                    self.engine.insert(layer, entity, attribute);
                } else if *was {
                    self.engine.remove(layer, entity, attribute);
                }
            }
        }
        undo.cells.push(noted);
    }

    /// Put back what the merges `undo` noted replaced, the last merge
    /// first: this batch is again what it was before the first of them.
    pub fn undo(&mut self, undo: Undo) {
        let cells = undo
            .cells
            .into_iter()
            .rev()
            .flat_map(|noted| noted.into_iter().rev());
        for (layer, entity, attribute, before, was) in cells {
            if was {
                self.engine.insert(layer.as_ref(), &entity, &attribute);
            } else {
                self.engine.remove(layer.as_ref(), &entity, &attribute);
            }
            let facts = match &layer {
                None => &mut self.facts,
                Some(layer) => self.layers.entry(layer.clone()).or_default(),
            };
            match before {
                Some(cell) => {
                    facts.entry(entity).or_default().insert(attribute, cell);
                }
                None => {
                    if let Some(attributes) = facts.get_mut(&entity) {
                        attributes.remove(&attribute);
                        if attributes.is_empty() {
                            facts.remove(&entity);
                        }
                    }
                }
            }
            if let Some(layer) = &layer
                && self.layers.get(layer).is_some_and(HashMap::is_empty)
            {
                self.layers.remove(layer);
            }
        }
        for (hash, before) in undo.assets.into_iter().rev() {
            match before {
                Some(change) => {
                    self.assets.insert(hash, change);
                }
                None => {
                    self.assets.remove(&hash);
                }
            }
        }
    }

    /// Borrowing iterator over every recorded `(entity, attribute,
    /// change)` triple bound for the primary; [`iter_in`](Self::iter_in)
    /// walks the writes into layers. Use this when you need to inspect the batch
    /// without consuming it — e.g. to extract tombstones from
    /// retracts without cloning the whole structure.
    pub fn iter(&self) -> impl Iterator<Item = (&Entity, &Relation, &Change)> {
        self.facts.iter().flat_map(|(entity, attrs)| {
            attrs
                .iter()
                .flat_map(move |(attr, changes)| changes.iter().map(move |c| (entity, attr, c)))
        })
    }

    /// Whether the batch records a change of the cell `the` of `of`
    /// bound for the primary: two hash lookups, nothing walked.
    pub fn writes_cell(&self, the: &Relation, of: &Entity) -> bool {
        self.facts
            .get(of)
            .is_some_and(|attributes| attributes.contains_key(the))
    }

    /// Whether any cell of this batch holds an assertion under
    /// cardinality one, which the transactor has yet to resolve.
    pub fn has_successions(&self) -> bool {
        self.iter().any(|(_, _, change)| change.elects())
    }

    /// The cells holding an assertion under cardinality one, each once.
    pub fn cells_with_successions(&self) -> Vec<(Relation, Entity)> {
        let mut cells = Vec::new();
        for (entity, attribute, change) in self.iter() {
            if change.elects() {
                let cell = (attribute.clone(), entity.clone());
                if !cells.contains(&cell) {
                    cells.push(cell);
                }
            }
        }
        cells
    }

    /// The cells bound for the primary that hold a retraction whose facts
    /// are not named ([`Change::unnamed`]), each once, in order: the ones to
    /// [name the retracted facts of](Self::name_retracted).
    pub fn cells_retracted_through(&self) -> Vec<(Relation, Entity)> {
        let mut cells: Vec<(Relation, Entity)> = self
            .iter()
            .filter(|(_, _, change)| change.unnamed())
            .map(|(of, the, _)| (the.clone(), of.clone()))
            .collect();
        cells.sort();
        cells.dedup();
        cells
    }

    /// Put in place of each such retraction of one cell bound for the primary
    /// the retractions of the facts it takes, of `held`, the values the cell
    /// holds, the one a read returns last, and of what the batch asserts
    /// there before it ([`Change::named`]).
    pub fn name_retracted(&mut self, the: &Relation, of: &Entity, held: Vec<Value>) {
        let Some(cell) = self
            .facts
            .get_mut(of)
            .and_then(|attributes| attributes.get_mut(the))
        else {
            return;
        };
        let mut held = HeldValues::from(held);
        *cell = take(cell)
            .into_iter()
            .flat_map(|change| change.named(&mut held))
            .collect();
    }

    /// The changes recorded for one cell, in order, taken out of the
    /// batch. The transactor settles a cell's choosing writes by taking
    /// its changes, deciding what each write succeeds, and putting the
    /// settled changes back with [`put_cell`](Self::put_cell).
    pub fn take_cell(&mut self, the: &Relation, of: &Entity) -> Vec<Change> {
        let Some(attributes) = self.facts.get_mut(of) else {
            return Vec::new();
        };
        let changes = attributes.remove(the).unwrap_or_default();
        if attributes.is_empty() {
            self.facts.remove(of);
        }
        changes
    }

    /// Take out every cell whose attribute `selects` accepts, each with its
    /// changes as recorded, in order, and return them as a batch of their
    /// own. Asset changes stay. A batch none of whose attributes is
    /// selected is left as it is, and nothing is allocated for it.
    pub fn take_cells<F: FnMut(&Relation) -> bool>(&mut self, mut selects: F) -> Changes {
        let mut taken = Changes::new();
        self.facts.retain(|entity, attributes| {
            let mut moved: Option<HashMap<Relation, Vec<Change>>> = None;
            attributes.retain(|attribute, changes| {
                if !selects(attribute) {
                    return true;
                }
                moved
                    .get_or_insert_with(HashMap::new)
                    .insert(attribute.clone(), take(changes));
                false
            });
            if let Some(moved) = moved {
                taken.facts.insert(entity.clone(), moved);
            }
            !attributes.is_empty()
        });
        if !self.engine.is_empty() {
            for (entity, attributes) in &taken.facts {
                for attribute in attributes.keys() {
                    if self.engine.remove(None, entity, attribute) {
                        taken.engine.insert(None, entity, attribute);
                    }
                }
            }
        }
        taken
    }

    /// Record `changes` for one cell, after whatever the cell holds, in
    /// the order given.
    pub fn put_cell(&mut self, the: Relation, of: Entity, changes: Vec<Change>) {
        if changes.is_empty() {
            return;
        }
        self.facts
            .entry(of)
            .or_default()
            .entry(the)
            .or_default()
            .extend(changes);
    }

    /// Drop every retraction of a claim `claims` asserts and does not
    /// retract, in the writes bound for the primary and in each layer's.
    /// A cell left with no change is removed.
    ///
    /// Induction calls it on a round's writes with what the round said of
    /// the claims the view holds: an assertion for each it asserted
    /// again, and a retraction for each a write under one succeeded. A
    /// claim asserted again is retracted and asserted in one instant, so
    /// it holds, and its retraction is not written; a claim a write
    /// succeeds is replaced, so its retraction stays.
    pub fn withdraw_retractions(&mut self, claims: &Changes) {
        fn withdraw(facts: &mut Facts, claims: &Facts) {
            for (of, attributes) in claims {
                let Some(held) = facts.get_mut(of) else {
                    continue;
                };
                for (the, asserted) in attributes {
                    let Some(cell) = held.get_mut(the) else {
                        continue;
                    };
                    let withdrawn = |is: &Value| {
                        asserted.iter().any(|claim| claim.asserted() == Some(is))
                            && !asserted
                                .iter()
                                .any(|claim| matches!(claim, Change::Retract(value) if value == is))
                    };
                    cell.retain(|change| match change {
                        Change::Retract(is) => !withdrawn(is),
                        Change::Assert(..)
                        | Change::AssertThrough(..)
                        | Change::RetractThrough(..) => true,
                    });
                    if cell.is_empty() {
                        held.remove(the);
                    }
                }
                if held.is_empty() {
                    facts.remove(of);
                }
            }
        }
        withdraw(&mut self.facts, &claims.facts);
        for (layer, claims) in &claims.layers {
            if let Some(facts) = self.layers.get_mut(layer) {
                withdraw(facts, claims);
                if facts.is_empty() {
                    self.layers.remove(layer);
                }
            }
        }
    }

    /// Convert the fact changes to a vec of instructions.
    ///
    /// Asset changes are not instructions and are left out: a caller that
    /// commits the batch drains them first with
    /// [`take_assets`](Self::take_assets), and any other caller refuses a
    /// batch that [`has_assets`](Self::has_assets). An assertion carries
    /// its cardinality into the instruction: the tree elects among the cell's
    /// stored claims when it applies one under cardinality one.
    ///
    /// The instructions come in entity then attribute order, a cell's
    /// in the order they were recorded. A batch records its facts in a
    /// hash map, whose order differs from one process to the next, and
    /// the tree buffers the writes it is handed and flushes by what has
    /// accumulated: handed the same facts in another order it wrote
    /// another set of intermediate nodes. In a fixed order, two commits
    /// of the same facts write the same blocks.
    ///
    /// Only the writes bound for the primary are among them: a batch's
    /// writes into layers are taken first
    /// ([`take_shares`](Self::take_shares)).
    ///
    /// A retraction through a type is one of the number itself, as nothing
    /// here knows what the cell holds: a caller that does names the fact it
    /// takes first ([`name_retracted`](Self::name_retracted)).
    pub fn into_instructions(self) -> Vec<Instruction> {
        let mut instructions = Vec::new();
        for (entity, attributes) in self.facts {
            for (attribute, operations) in attributes {
                for operation in operations {
                    let instruction = match operation {
                        Change::Assert(value, cardinality) => Instruction::Assert(
                            Fact {
                                the: attribute.clone(),
                                of: entity.clone(),
                                is: value,
                            },
                            cardinality,
                        ),
                        Change::AssertThrough(value, lens) => Instruction::AssertThrough(
                            Fact {
                                the: attribute.clone(),
                                of: entity.clone(),
                                is: value,
                            },
                            lens,
                        ),
                        Change::Retract(value) | Change::RetractThrough(value, ..) => {
                            Instruction::Retract(Fact {
                                the: attribute.clone(),
                                of: entity.clone(),
                                is: value,
                            })
                        }
                    };
                    instructions.push(instruction);
                }
            }
        }
        let cell = |instruction: &Instruction| {
            let fact = instruction.fact();
            (fact.of.clone(), fact.the.clone())
        };
        instructions.sort_by_cached_key(cell);
        instructions
    }
}

/// What merges into a [`Changes`] replaced, noted by
/// [`Changes::merge_noting`] for [`Changes::undo`]: each cell a merge
/// touched, with what it held before (nothing, for a cell the merge
/// made), and each asset change likewise, in the order they were touched.
#[derive(Debug, Default)]
pub struct Undo {
    /// The cells each merge touched, a list per merge, in merge order.
    cells: Vec<Vec<NotedCell>>,
    assets: Vec<(Blake3Hash, Option<AssetChange>)>,
}

/// A cell a noted merge touched: the layer it is written into (none for
/// the primary), its entity and attribute, what it held before, and
/// whether it was the engine's alone (see [`Update::record`]).
type NotedCell = (Option<Entity>, Entity, Relation, Option<Vec<Change>>, bool);

/// Merge `other`'s cells into `into`, the cells of the primary or of
/// `layer`, noting what each held before in `undo`.
fn merge_cells(into: &mut Facts, other: Facts, layer: Option<&Entity>, noted: &mut Vec<NotedCell>) {
    use std::collections::hash_map::Entry;
    for (entity, attributes) in other {
        if attributes.is_empty() {
            continue;
        }
        let cells = into.entry(entity.clone()).or_default();
        for (attribute, changes) in attributes {
            let cell = match cells.entry(attribute.clone()) {
                Entry::Occupied(cell) => {
                    noted.push((
                        layer.cloned(),
                        entity.clone(),
                        attribute,
                        Some(cell.get().clone()),
                        false,
                    ));
                    cell.into_mut()
                }
                Entry::Vacant(cell) => {
                    noted.push((layer.cloned(), entity.clone(), attribute, None, false));
                    cell.insert(Vec::new())
                }
            };
            for change in changes {
                match change {
                    Change::Assert(value, cardinality) => associate_cell(cell, value, cardinality),
                    Change::AssertThrough(value, lens) => associate_cell_through(cell, value, lens),
                    Change::Retract(_) | Change::RetractThrough(..) => cell.push(change),
                }
            }
        }
    }
}

/// Record an assertion of `is` under `cardinality` in `cell`.
fn associate_cell(cell: &mut Vec<Change>, is: Value, cardinality: Cardinality) {
    // A write under cardinality one succeeds the cell's newest claim.
    // The writes of one batch stand at one edition, so the batch's own
    // earlier such write is that claim only when it is the cell's
    // latest change and no other assertion of the cell came before
    // it: then it would be retracted the moment it landed, and this
    // write succeeds what it succeeded, so it takes its place. With
    // another assertion of the cell in the batch the two claims
    // stand equal and either may be the one elected, so every write
    // stays, in order, and is replayed as written. Only claims of the
    // written value's stratum count: an assertion of another stratum is
    // of another relation, which the write succeeds none of.
    if cardinality == Cardinality::One && succeeds_last(cell, &is) {
        cell.pop();
    }
    cell.push(Change::Assert(is, cardinality));
}

/// Whether the latest change of `cell` is a write under cardinality one that
/// a write of `is` under it succeeds, whatever the line holds: it is the
/// cell's one assertion of the stratum of `is` (see [`associate_cell`]).
fn succeeds_last(cell: &[Change], is: &Value) -> bool {
    let stratum = is.stratum();
    cell.split_last().is_some_and(|(last, before)| {
        last.elects()
            && last.value().stratum() == stratum
            && before.iter().all(|change| {
                change
                    .asserted()
                    .is_none_or(|value| value.stratum() != stratum)
            })
    })
}

/// Record an assertion of `is` under cardinality one through `lens` in
/// `cell`, to leave what the writes leave replayed in order.
fn associate_cell_through(cell: &mut Vec<Change>, is: Value, lens: ValueDataType) {
    // After an earlier write of the batch that this one succeeds, the cell
    // holds that write's number, or one the write's own type reads as it.
    // Under no type, or this one, that says what the cell reads as through
    // `lens` whatever the line holds: as `is`, and this write changes
    // nothing, or as another number, and it takes the earlier's place and
    // writes. It is not compared through the type again: over a stored 4.3
    // an integer 5 and then 4 leave 4, as they do in two batches. Under
    // another type it depends on the line, so both stay, in order. So it
    // does where `lens` does not see the earlier number, as `natural:8` does
    // not see a 300: an older claim of the line may be what it reads.
    if succeeds_last(cell, &is)
        && let Some(earlier) = cell.last()
        && earlier.lens().is_none_or(|earlier| earlier == lens)
        && earlier.value().clone().viewed_as(lens).is_some()
    {
        if !earlier.value().reads_through(&is, Some(lens)) {
            cell.pop();
            cell.push(Change::Assert(is, Cardinality::One));
        }
        return;
    }
    cell.push(Change::AssertThrough(is, lens));
}

impl Update for Changes {
    fn associate(&mut self, the: Relation, of: Entity, is: Value, cardinality: Cardinality) {
        self.application_write(None, &the, &of);
        let cell = self.facts.entry(of).or_default().entry(the).or_default();
        associate_cell(cell, is, cardinality);
    }

    fn associate_through(
        &mut self,
        the: Relation,
        of: Entity,
        is: Value,
        cardinality: Cardinality,
        lens: Option<ValueDataType>,
    ) {
        let Some(lens) = lens.filter(|lens| lens.compares(&is, cardinality)) else {
            return self.associate(the, of, is, cardinality);
        };
        self.application_write(None, &the, &of);
        let cell = self.facts.entry(of).or_default().entry(the).or_default();
        associate_cell_through(cell, is, lens);
    }

    fn dissociate(&mut self, the: Relation, of: Entity, is: Value) {
        self.application_write(None, &the, &of);
        self.facts
            .entry(of)
            .or_default()
            .entry(the)
            .or_default()
            .push(Change::Retract(is));
    }

    fn dissociate_through(
        &mut self,
        the: Relation,
        of: Entity,
        is: Value,
        cardinality: Cardinality,
        lens: Option<ValueDataType>,
    ) {
        self.application_write(None, &the, &of);
        self.facts
            .entry(of)
            .or_default()
            .entry(the)
            .or_default()
            .push(Change::retraction(is, cardinality, lens));
    }

    fn associate_in(
        &mut self,
        layer: Entity,
        the: Relation,
        of: Entity,
        is: Value,
        cardinality: Cardinality,
    ) {
        self.application_write(Some(&layer), &the, &of);
        let cell = self
            .layers
            .entry(layer)
            .or_default()
            .entry(of)
            .or_default()
            .entry(the)
            .or_default();
        associate_cell(cell, is, cardinality);
    }

    fn associate_through_in(
        &mut self,
        layer: Entity,
        the: Relation,
        of: Entity,
        is: Value,
        cardinality: Cardinality,
        lens: Option<ValueDataType>,
    ) {
        let Some(lens) = lens.filter(|lens| lens.compares(&is, cardinality)) else {
            return self.associate_in(layer, the, of, is, cardinality);
        };
        self.application_write(Some(&layer), &the, &of);
        let cell = self
            .layers
            .entry(layer)
            .or_default()
            .entry(of)
            .or_default()
            .entry(the)
            .or_default();
        associate_cell_through(cell, is, lens);
    }

    fn dissociate_in(&mut self, layer: Entity, the: Relation, of: Entity, is: Value) {
        self.application_write(Some(&layer), &the, &of);
        self.layers
            .entry(layer)
            .or_default()
            .entry(of)
            .or_default()
            .entry(the)
            .or_default()
            .push(Change::Retract(is));
    }

    fn dissociate_through_in(
        &mut self,
        layer: Entity,
        the: Relation,
        of: Entity,
        is: Value,
        cardinality: Cardinality,
        lens: Option<ValueDataType>,
    ) {
        self.application_write(Some(&layer), &the, &of);
        self.layers
            .entry(layer)
            .or_default()
            .entry(of)
            .or_default()
            .entry(the)
            .or_default()
            .push(Change::retraction(is, cardinality, lens));
    }

    fn record(&mut self, the: Relation, of: Entity, is: Value, cardinality: Cardinality) {
        self.engine_write(None, &the, &of);
        let cell = self.facts.entry(of).or_default().entry(the).or_default();
        associate_cell(cell, is, cardinality);
    }

    fn unrecord(&mut self, the: Relation, of: Entity, is: Value) {
        self.engine_write(None, &the, &of);
        self.facts
            .entry(of)
            .or_default()
            .entry(the)
            .or_default()
            .push(Change::Retract(is));
    }

    fn record_in(
        &mut self,
        layer: Entity,
        the: Relation,
        of: Entity,
        is: Value,
        cardinality: Cardinality,
    ) {
        self.engine_write(Some(&layer), &the, &of);
        let cell = self
            .layers
            .entry(layer)
            .or_default()
            .entry(of)
            .or_default()
            .entry(the)
            .or_default();
        associate_cell(cell, is, cardinality);
    }

    fn unrecord_in(&mut self, layer: Entity, the: Relation, of: Entity, is: Value) {
        self.engine_write(Some(&layer), &the, &of);
        self.layers
            .entry(layer)
            .or_default()
            .entry(of)
            .or_default()
            .entry(the)
            .or_default()
            .push(Change::Retract(is));
    }

    fn import(&mut self, asset: Asset) {
        self.change_asset(AssetChange::Import(asset));
    }

    fn discard(&mut self, asset: Asset) {
        self.change_asset(AssetChange::Discard(asset));
    }
}

impl IntoIterator for Changes {
    type Item = Instruction;
    type IntoIter = IntoIter<Instruction>;

    fn into_iter(self) -> Self::IntoIter {
        self.into_instructions().into_iter()
    }
}

/// A [`Stream`] adapter that drains [`Changes`] into [`Instruction`]s.
pub struct ChangeStream {
    iter: IntoIter<Instruction>,
}

/// A batch collected from instructions, each recorded as the change it
/// stands for: what a caller holding instructions hands a transaction.
impl FromIterator<Instruction> for Changes {
    fn from_iter<I: IntoIterator<Item = Instruction>>(instructions: I) -> Self {
        let mut changes = Changes::new();
        for instruction in instructions {
            match instruction {
                Instruction::Assert(a, cardinality) => {
                    changes.associate(a.the, a.of, a.is, cardinality)
                }
                Instruction::AssertThrough(a, lens) => {
                    changes.associate_through(a.the, a.of, a.is, Cardinality::One, Some(lens))
                }
                Instruction::Retract(a) => changes.dissociate(a.the, a.of, a.is),
            }
        }
        changes
    }
}

impl From<Changes> for ChangeStream {
    fn from(changes: Changes) -> Self {
        Self {
            iter: changes.into_iter(),
        }
    }
}

impl Stream for ChangeStream {
    type Item = Instruction;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(self.iter.next())
    }
}

/// The full sort key for a [`Fact`] — `(the, of, value_tail)`.
///
/// - `the` / `of` — raw attribute / entity key bytes.
/// - `value_tail` — the key's value tail bytes (see below).
///
/// # Why this exact component order
///
/// The corpus keeps three indexes, each a byte key (see
/// `dialog_corpus::key`):
///
/// ```text
///   EAV:  tag | entity    | attribute | value_tail
///   AEV:  tag | attribute | entity    | value_tail
///   VAE:  tag | value_tail | attribute | entity
/// ```
///
/// A query scan pins whichever dimension the selector constrains and
/// streams the rest in that index's byte order. The pinned dimension
/// is constant across the whole scan, so it drops out of the
/// comparison — what's left is the index's *residual* order:
///
/// ```text
///   .of(entity)    → EAV → residual (attribute, value_tail)
///   .the(attr)     → AEV → residual (entity,    value_tail)
///   .is(value)     → VAE → residual (attribute, entity)
/// ```
///
/// `SortKey = (attribute, entity, value_tail)` is the **unique**
/// total order whose restriction (delete the pinned component)
/// reproduces every one of those residuals:
///
/// - lock `entity`  → `attribute` is the next live component ✓ (EAV)
/// - lock `value`   → `value_tail` drops out, `attribute` is next ✓ (VAE)
/// - lock `attribute` → `attribute` itself drops out, `entity` is
///   next ✓ (AEV)
///
/// In every mode the next live component after the pinned one is
/// exactly the dimension that index sorts by next. So sorting any
/// source's output by `SortKey` yields the same order the tree's
/// scan would for that selector — which is what lets the query
/// layer's k-way merge interleave a branch scan and a `Changes`
/// overlay (or two branches) into the order a single physical tree
/// containing all of them would produce. It also holds for
/// multi-constraint selectors:
/// pinning two dimensions just removes both from the comparison.
///
/// The value-tail component (vs. the bare `(the, of)` group key) also
/// fixes interleaving *within* a cardinality-many group: same-`(the,
/// of)` items from different streams order by their value tail rather
/// than by stream index.
///
/// The third component is the key's *value tail* (the type byte followed by
/// the value slot, plus a spilled value's trailing whole-value hash), not a
/// bare type discriminant plus reference: the tree orders same-`(the, of)`
/// facts by exactly those tail bytes. A spilled value's slot holds the encoded
/// prefix of its raw bytes, so it sorts INTO its type band next to inline
/// values, and folding the whole tail into one component reproduces that
/// ordering; splitting the type out and comparing a reference separately would
/// not.
pub type SortKey = (Vec<u8>, Vec<u8>, Vec<u8>);

/// Compute the [`SortKey`] for a fact.
///
/// Uses the same entity/attribute bytes and value tail the tree's own index
/// keys are built from (`EntityKey::from(&Fact)` and friends), so a
/// `SortKey` sort reproduces the tree's byte order exactly, not just an
/// approximation of it. In particular the value component is the value tail the
/// key carries, so same-`(the, of, type)` facts order by value exactly as the
/// tree does. See [`SortKey`] for why the component order is correct across all
/// three scan modes.
///
/// `manifest` must be the format of the tree this ordering is compared against:
/// it decides whether the value spills and how much of it the tail carries, so
/// a different manifest would sort a boundary-sized value into a different
/// position than the tree puts it.
pub fn sort_key(fact: &Fact, manifest: &Manifest) -> SortKey {
    (
        fact.the.as_str().as_bytes().to_vec(),
        fact.of.as_str().as_bytes().to_vec(),
        value_tail_bytes(&fact.is, manifest),
    )
}

/// `Statement` for a [`Changes`] batch — replays every recorded
/// [`Change`] and asset change into the target [`Update`].
///
/// Lets a `Changes` value act anywhere a single statement does: e.g.
/// folding pre-built changes into another transaction, or asserting
/// a changes-shaped overlay into a query session. `Assert` maps to
/// `associate` on the target, with its cardinality; `Retract` maps to
/// `dissociate`.
///
/// Retracting a batch inverts its asset changes as it inverts its facts:
/// an import becomes a discard and a discard an import.
impl Statement for Changes {
    /// Replay every change into `update` as it was recorded, each
    /// assertion under its cardinality, so a batch asserted into another
    /// keeps what its writes meant. A cell the engine alone wrote
    /// ([`Update::record`]) is replayed as the engine's.
    fn assert(mut self, update: &mut impl Update) {
        for change in self.take_assets() {
            match change {
                AssetChange::Import(asset) => update.import(asset),
                AssetChange::Discard(asset) => update.discard(asset),
            }
        }
        let engine = take(&mut self.engine);
        for (entity, attributes) in self.facts {
            for (attribute, changes) in attributes {
                let recorded = engine.contains(None, &entity, &attribute);
                for change in changes {
                    match (change, recorded) {
                        (Change::Assert(value, cardinality), false) => {
                            update.associate(attribute.clone(), entity.clone(), value, cardinality)
                        }
                        (Change::Assert(value, cardinality), true) => {
                            update.record(attribute.clone(), entity.clone(), value, cardinality)
                        }
                        (Change::AssertThrough(value, lens), false) => update.associate_through(
                            attribute.clone(),
                            entity.clone(),
                            value,
                            Cardinality::One,
                            Some(lens),
                        ),
                        (Change::AssertThrough(value, _), true) => update.record(
                            attribute.clone(),
                            entity.clone(),
                            value,
                            Cardinality::One,
                        ),
                        (Change::Retract(value), false) => {
                            update.dissociate(attribute.clone(), entity.clone(), value)
                        }
                        (Change::RetractThrough(value, cardinality, lens), false) => update
                            .dissociate_through(
                                attribute.clone(),
                                entity.clone(),
                                value,
                                cardinality,
                                lens,
                            ),
                        (Change::Retract(value) | Change::RetractThrough(value, ..), true) => {
                            update.unrecord(attribute.clone(), entity.clone(), value)
                        }
                    }
                }
            }
        }
        for (layer, facts) in self.layers {
            for (entity, attributes) in facts {
                for (attribute, changes) in attributes {
                    let recorded = engine.contains(Some(&layer), &entity, &attribute);
                    for change in changes {
                        let (layer, the, of) = (layer.clone(), attribute.clone(), entity.clone());
                        match (change, recorded) {
                            (Change::Assert(is, cardinality), false) => {
                                update.associate_in(layer, the, of, is, cardinality)
                            }
                            (Change::Assert(is, cardinality), true) => {
                                update.record_in(layer, the, of, is, cardinality)
                            }
                            (Change::AssertThrough(is, lens), false) => update
                                .associate_through_in(
                                    layer,
                                    the,
                                    of,
                                    is,
                                    Cardinality::One,
                                    Some(lens),
                                ),
                            (Change::AssertThrough(is, _), true) => {
                                update.record_in(layer, the, of, is, Cardinality::One)
                            }
                            (Change::Retract(is), false) => {
                                update.dissociate_in(layer, the, of, is)
                            }
                            (Change::RetractThrough(is, cardinality, lens), false) => {
                                update.dissociate_through_in(layer, the, of, is, cardinality, lens)
                            }
                            (Change::Retract(is) | Change::RetractThrough(is, ..), true) => {
                                update.unrecord_in(layer, the, of, is)
                            }
                        }
                    }
                }
            }
        }
    }

    fn retract(mut self, update: &mut impl Update) {
        for change in self.take_assets() {
            match change {
                AssetChange::Import(asset) => update.discard(asset),
                AssetChange::Discard(asset) => update.import(asset),
            }
        }
        // Inverse: asserts become retracts; existing retracts become
        // appends. Symmetric so `c.assert(t); c.retract(t);` round-trips
        // when `t` is a fresh target. A cell the engine alone wrote is
        // inverted as the engine's.
        for (layer, mut share) in self.take_shares() {
            let engine = share.take_machinery();
            for (instruction, recorded) in share
                .into_instructions()
                .into_iter()
                .map(|instruction| (instruction, false))
                .chain(engine.into_instructions().into_iter().map(|i| (i, true)))
            {
                let layer = layer.clone();
                match (instruction, recorded) {
                    (Instruction::Assert(a, _) | Instruction::AssertThrough(a, _), false) => {
                        update.dissociate_in(layer, a.the, a.of, a.is)
                    }
                    (Instruction::Assert(a, _) | Instruction::AssertThrough(a, _), true) => {
                        update.unrecord_in(layer, a.the, a.of, a.is)
                    }
                    (Instruction::Retract(a), false) => {
                        update.associate_in(layer, a.the, a.of, a.is, Cardinality::Many)
                    }
                    (Instruction::Retract(a), true) => {
                        update.record_in(layer, a.the, a.of, a.is, Cardinality::Many)
                    }
                }
            }
        }
        let engine = self.take_machinery();
        for (instruction, recorded) in self
            .into_instructions()
            .into_iter()
            .map(|instruction| (instruction, false))
            .chain(engine.into_instructions().into_iter().map(|i| (i, true)))
        {
            match (instruction, recorded) {
                (Instruction::Assert(a, _) | Instruction::AssertThrough(a, _), false) => {
                    update.dissociate(a.the, a.of, a.is)
                }
                (Instruction::Assert(a, _) | Instruction::AssertThrough(a, _), true) => {
                    update.unrecord(a.the, a.of, a.is)
                }
                (Instruction::Retract(a), false) => {
                    update.associate(a.the, a.of, a.is, Cardinality::Many)
                }
                (Instruction::Retract(a), true) => {
                    update.record(a.the, a.of, a.is, Cardinality::Many)
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    /// What a cell holding `held`, the oldest first, holds after `cell` is
    /// written, change by change, each settled as a transactor settles it.
    fn written(held: &[super::Value], cell: &[super::Change]) -> Vec<super::Value> {
        use super::{Cardinality, Edition, Settled, Standing};
        let at = |version: u64| Standing::new(Some((Edition::new(version), [0; 32])));
        let mut claims: Vec<_> = (1..)
            .zip(held)
            .map(|(version, is)| (is.clone(), at(version)))
            .collect();
        for (version, change) in (10..).zip(cell) {
            let Some(value) = change.asserted() else {
                claims.retain(|(is, _)| is != change.value());
                continue;
            };
            if change.cardinality() == Some(Cardinality::One) {
                let contenders = claims.iter().map(|(is, at)| (is, Some(at)));
                match Cardinality::settle(contenders, value, change.lens()) {
                    Settled::Held(_) => continue,
                    Settled::Renews(newest) | Settled::Succeeds(Some(newest)) => {
                        claims.remove(newest);
                    }
                    Settled::Succeeds(None) => {}
                }
            }
            claims.retain(|(is, _)| is != value);
            claims.push((value.clone(), at(version)));
        }
        claims.into_iter().map(|(is, _)| is).collect()
    }

    /// Writes of one cell in one batch leave what they leave in a batch
    /// each, whatever types they are written through and whatever the cell
    /// held, two numbers as a merge leaves it included, though a batch keeps
    /// only the last of some.
    #[dialog_common::test]
    fn writes_through_types_in_one_batch_leave_what_they_leave_in_order() {
        use super::{Cardinality, Changes, Entity, Relation, Update as _, Value};
        use crate::ValueDataType;
        let numbers = [
            Value::UnsignedInt(4),
            Value::UnsignedInt(5),
            Value::Float(4.3),
            Value::Float(4.7),
            Value::SignedInt(-5),
            Value::Float(-4.3),
            Value::UnsignedInt(300),
        ];
        let lenses = [
            None,
            Some(ValueDataType::SignedInt),
            Some(ValueDataType::UnsignedInt),
            Some(ValueDataType::Float),
            Some(ValueDataType::U8),
        ];
        let the: Relation = "p/score".parse().expect("a relation");
        let of: Entity = "p:1".parse().expect("an entity");
        let writes: Vec<_> = numbers
            .iter()
            .flat_map(|is| lenses.map(|lens| (is, lens)))
            .collect();
        let batch = |writes: &[(&Value, Option<ValueDataType>)]| {
            let mut changes = Changes::new();
            for (is, lens) in writes {
                changes.associate_through(
                    the.clone(),
                    of.clone(),
                    (*is).clone(),
                    Cardinality::One,
                    *lens,
                );
            }
            changes
                .iter()
                .map(|(_, _, change)| change.clone())
                .collect::<Vec<_>>()
        };
        let agree = |held: &[Value], writes: &[(&Value, Option<ValueDataType>)]| {
            let each: Vec<_> = writes.iter().flat_map(|write| batch(&[*write])).collect();
            let (batch, each) = (written(held, &batch(writes)), written(held, &each));
            // The newest stands last, and is what a read returns. Over two
            // claims a batch may leave the older, which no read returns.
            assert_eq!(batch.last(), each.last(), "{writes:?} over {held:?}");
            if held.len() < 2 {
                assert_eq!(batch, each, "{writes:?} over {held:?}");
            }
        };
        for one in &writes {
            for two in &writes {
                agree(&[], &[*one, *two]);
                for older in &numbers {
                    for newer in numbers.iter().filter(|newer| *newer != older) {
                        agree(&[older.clone(), newer.clone()], &[*one, *two]);
                    }
                }
                for three in &writes {
                    agree(&[Value::Float(4.3)], &[*one, *two, *three]);
                    agree(&[Value::Float(-4.3)], &[*one, *two, *three]);
                }
            }
        }
    }

    /// A retraction through a type is one of the claim a read through the
    /// type returns as its number, what the batch asserts before it counted,
    /// and of the number itself where the read returns another.
    #[dialog_common::test]
    fn a_retraction_through_a_type_names_the_claim_the_type_reads() {
        use super::{Cardinality, Change, Changes, Entity, Relation, Update as _, Value};
        use crate::ValueDataType::{Float, SignedInt, UnsignedInt};
        let the: Relation = "p/score".parse().expect("a relation");
        let of: Entity = "p:1".parse().expect("an entity");
        let (four, five) = (Value::UnsignedInt(4), Value::UnsignedInt(5));
        let float = Value::Float;
        let (integer, natural) = (Some(SignedInt), Some(UnsignedInt));
        for (held, before, lens, gone) in [
            (vec![float(4.3)], None, integer, float(4.3)),
            // Of two that read as 4, the newest, and the other stays.
            (vec![float(4.3), float(4.7)], None, integer, float(4.7)),
            (vec![float(4.7), float(4.3)], None, integer, float(4.3)),
            // The type reads a 5, so no 4.3 was read as 4.
            (vec![float(4.3), five.clone()], None, integer, four.clone()),
            // A natural does not see the newer, negative number.
            (vec![float(4.3), float(-4.3)], None, natural, float(4.3)),
            (vec![], None, integer, four.clone()),
            (vec![float(4.3)], None, Some(Float), four.clone()),
            (vec![float(4.3)], None, None, four.clone()),
            // What the batch wrote before it is what it reads: a 4.9, and no
            // integer 4 over a 4.3, which writes nothing.
            (vec![], Some((float(4.9), None)), integer, float(4.9)),
            (
                vec![float(4.3)],
                Some((four.clone(), integer)),
                integer,
                float(4.3),
            ),
            (
                vec![float(4.3)],
                Some((five.clone(), integer)),
                integer,
                four.clone(),
            ),
        ] {
            let mut changes = Changes::new();
            let one = Cardinality::One;
            if let Some((is, lens)) = before.clone() {
                changes.associate_through(the.clone(), of.clone(), is, one, lens);
            }
            changes.dissociate_through(the.clone(), of.clone(), four.clone(), one, lens);
            changes.name_retracted(&the, &of, held.clone());
            let last = changes.iter().last().map(|(_, _, change)| change.clone());
            assert_eq!(
                last,
                Some(Change::Retract(gone)),
                "4 through {lens:?} over {held:?} after {before:?}"
            );
        }
    }

    /// A retraction under one takes the claim a read returns, where that is
    /// the value, and no older one; under many it takes every claim that
    /// reads as the value. A value the cell does not hold is retracted as
    /// itself, for a layer that hides it beneath.
    #[dialog_common::test]
    fn a_retraction_takes_what_its_cardinality_reads() {
        use super::{Cardinality, Change, Changes, Entity, Relation, Update as _, Value};
        use crate::ValueDataType::SignedInt;
        use Cardinality::{Many, One};
        let the: Relation = "p/tag".parse().expect("a relation");
        let of: Entity = "p:1".parse().expect("an entity");
        let text = |text: &str| Value::String(text.into());
        let (dairy, organic) = (text("dairy"), text("organic"));
        let both = vec![dairy.clone(), organic.clone()];
        let (four, five, float) = (Value::UnsignedInt(4), Value::UnsignedInt(5), Value::Float);
        for (held, is, cardinality, lens, gone) in [
            (both.clone(), &organic, One, None, vec![organic.clone()]),
            (both.clone(), &dairy, One, None, vec![]),
            (both.clone(), &dairy, Many, None, vec![dairy.clone()]),
            (
                vec![organic.clone()],
                &dairy,
                One,
                None,
                vec![dairy.clone()],
            ),
            // A number that is the newest is the cell's value, so a
            // retraction of the text takes nothing, as a read of the text
            // written out finds nothing. Beneath the text, it hides none.
            (vec![dairy.clone(), five.clone()], &dairy, One, None, vec![]),
            (
                vec![five.clone(), dairy.clone()],
                &dairy,
                One,
                None,
                vec![dairy.clone()],
            ),
            (vec![four.clone(), five.clone()], &four, One, None, vec![]),
            (
                vec![four.clone(), five.clone()],
                &four,
                One,
                Some(SignedInt),
                vec![],
            ),
            (
                vec![float(4.3), five.clone(), float(4.7)],
                &four,
                Many,
                Some(SignedInt),
                vec![float(4.3), float(4.7)],
            ),
            (vec![float(4.3)], &four, Many, None, vec![four.clone()]),
        ] {
            let mut changes = Changes::new();
            changes.dissociate_through(the.clone(), of.clone(), is.clone(), cardinality, lens);
            changes.name_retracted(&the, &of, held.clone());
            let named: Vec<_> = changes
                .iter()
                .map(|(_, _, change)| change.clone())
                .collect();
            let gone: Vec<_> = gone.into_iter().map(Change::Retract).collect();
            assert_eq!(
                named, gone,
                "{is:?} under {cardinality} through {lens:?} over {held:?}"
            );
        }
    }

    /// Undoing a batch takes out the values it wrote and no other: a 4
    /// written through an integer over a 4.3 leaves the 4.3 when undone.
    #[dialog_common::test]
    fn undoing_a_write_through_a_type_retracts_the_value_itself() {
        use super::{Cardinality, Change, Changes, Statement as _, Update as _, Value};
        use crate::ValueDataType::SignedInt;
        let mut wrote = Changes::new();
        wrote.associate_through(
            "p/score".parse().expect("a relation"),
            "p:1".parse().expect("an entity"),
            Value::UnsignedInt(4),
            Cardinality::One,
            Some(SignedInt),
        );
        let mut undone = Changes::new();
        wrote.retract(&mut undone);
        let undone: Vec<_> = undone.iter().map(|(_, _, change)| change.clone()).collect();
        assert_eq!(undone, [Change::Retract(Value::UnsignedInt(4))]);
    }

    /// A write through a type is held where the newest claim the type sees
    /// reads as its value, and succeeds the newest of all otherwise.
    #[dialog_common::test]
    fn a_write_is_settled_among_the_claims_its_type_sees() {
        use super::{Cardinality, Edition, Settled, Standing, Value};
        use crate::ValueDataType::{SignedInt, UnsignedInt};
        let at = |version: u64| Standing::new(Some((Edition::new(version), [0; 32])));
        let (older, newer) = (at(1), at(2));
        let claims = [
            (&Value::Float(4.3), Some(&older)),
            (&Value::Float(-4.3), Some(&newer)),
        ];
        let settle = |is: Value, lens| Cardinality::settle(claims, &is, lens);
        let four = Value::UnsignedInt(4);
        // A natural does not see the newer, negative number.
        assert_eq!(settle(four.clone(), Some(UnsignedInt)), Settled::Held(0));
        assert_eq!(
            settle(Value::UnsignedInt(5), Some(UnsignedInt)),
            Settled::Succeeds(Some(1))
        );
        // An integer does, and reads it as -5.
        assert_eq!(
            settle(four.clone(), Some(SignedInt)),
            Settled::Succeeds(Some(1))
        );
        assert_eq!(
            settle(Value::SignedInt(-5), Some(SignedInt)),
            Settled::Held(1)
        );
        assert_eq!(
            settle(Value::SignedInt(-5), None),
            Settled::Succeeds(Some(1))
        );
        assert_eq!(
            Cardinality::settle([], &four, Some(SignedInt)),
            Settled::Succeeds(None)
        );
    }

    /// A cell holds what a commit writes into it where it holds every value
    /// and a read of any answers the one that wins among equals, whatever
    /// order they are written in. A value written through a type is read
    /// through it, and asks no more alone.
    #[dialog_common::test]
    fn a_cell_holds_the_writes_of_a_commit_together() {
        use super::{Cardinality, Change, Edition, Settled, Standing, Value, Written};
        use crate::ValueDataType::UnsignedInt;
        let at = |version: u64| Standing::new(Some((Edition::new(version), [0; 32])));
        let (older, newer) = (at(1), at(2));
        let mut texts = ["p", "q"].map(|text| Value::String(text.into()));
        let mut number = Value::UnsignedInt(3);
        // A text that loses to the number among equals, or a number that
        // loses to the text.
        texts.sort_by_key(Value::tiebreak);
        while texts[0].tiebreak() >= number.tiebreak() {
            let Value::UnsignedInt(next) = number else {
                unreachable!("a natural")
            };
            number = Value::UnsignedInt(next + 1);
        }
        let text = texts[0].clone();
        let one = |value: &Value| Change::Assert(value.clone(), Cardinality::One);
        let through = Change::AssertThrough(number.clone(), UnsignedInt);
        let stands = |text_at, number_at, writes: &[Change]| {
            let claims = [(&text, Some(text_at)), (&number, Some(number_at))];
            let forward = Cardinality::stands(claims, writes.iter().map(Written::from));
            let back = Cardinality::stands(claims, writes.iter().rev().map(Written::from));
            assert_eq!(forward, back);
            forward
        };
        // Both are held, and a read of any answers one of them.
        let both = [one(&text), one(&number)];
        for (text_at, number_at) in [(&older, &older), (&older, &newer), (&newer, &older)] {
            assert!(stands(text_at, number_at, &both));
        }
        // Alone, each has to be the newest.
        assert!(!stands(&older, &newer, &both[..1]));
        assert!(stands(&older, &newer, &both[1..]));
        // Beside a value the cell does not hold, what it holds stands.
        let other = one(&Value::String("other".into()));
        assert!(stands(&older, &newer, &[other, one(&number)]));
        let many = Change::Assert(text.clone(), Cardinality::Many);
        assert!(stands(&newer, &older, &[many, one(&number)]));
        // What the commit takes out stands over nothing.
        let gone = Change::Retract(number.clone());
        assert!(stands(&older, &newer, &[gone, one(&text)]));
        // A third value is newer than both: they are written again, but for
        // one through a type.
        let third = Value::Boolean(true);
        let claims = [
            (&text, Some(&older)),
            (&number, Some(&older)),
            (&third, Some(&newer)),
        ];
        let writes = [one(&text), through];
        assert!(!Cardinality::stands(
            claims,
            writes.iter().map(Written::from)
        ));
        let settle =
            |write: &Change| Cardinality::settle_beside(claims, write.value(), write.lens(), false);
        assert_eq!(settle(&writes[0]), Settled::Renews(0));
        assert_eq!(settle(&writes[1]), Settled::Held(1));
    }

    /// A successor stands strictly after the claim it succeeds and
    /// before any claim of a newer version, however the values compare:
    /// the order a `last` election runs on.
    #[dialog_common::test]
    fn a_successor_stands_after_its_claim_and_before_a_newer_one() {
        use super::{Cardinality, Edition, Standing, Value};
        let claim = Standing::new(Some((Edition::new(3), [1; 32])));
        let at = |succession: u32| Standing {
            succession,
            ..claim.clone()
        };
        let (successor, twice) = (at(1), at(2));
        let newer_hash = Standing::new(Some((Edition::new(3), [2; 32])));
        let newer_version = Standing::new(Some((Edition::new(4), [0; 32])));
        assert!(successor > claim);
        assert!(twice > successor);
        assert!(newer_hash > twice);
        assert!(newer_version > twice);
        assert_eq!(successor.succession, 1);
        assert_eq!(twice.succession, 2);
        // The successor's lesser value does not hold it back.
        let (todo, triage) = (Value::String("todo".into()), Value::String("triage".into()));
        assert!(Cardinality::newer(
            (&todo, Some(&successor)),
            (&triage, Some(&claim))
        ));
        assert!(!Cardinality::newer(
            (&triage, Some(&claim)),
            (&todo, Some(&successor))
        ));
    }

    /// A value stands as the newest claim beside the one it was drawn from,
    /// and of two that stand as one newer claim the one drawn from the newer
    /// is elected. What two derivations of one value stand as is the same
    /// whichever is met first, and says as much as either.
    #[dialog_common::test]
    fn a_derived_value_stands_as_the_newest_claim_beside_its_own() {
        use super::{Edition, Standing};
        let at = |edition: u64| Standing::new(Some((Edition::new(edition), [0; 32])));
        let (first, second, beside) = (at(1), at(2), at(5));
        let (older, newer) = (first.beside(&beside), second.beside(&beside));
        assert!(newer > older);
        assert!(older > at(4) && newer < at(6));
        assert_eq!(beside.beside(&beside), beside);
        assert_eq!(older.beside(&at(7)), first.beside(&at(7)));

        // The bytes a row of a scan spends on where it stands.
        assert!(size_of::<Option<Standing>>() <= 56);
        assert!(at(u64::MAX) > at(u64::MAX - 3));
        assert!(at(0) > Standing::new(None) && !Standing::new(None).is_versioned());

        // One derivation is the newer, the other drawn from the newer claim.
        let (one, other) = (at(1).beside(&at(5)), at(3).beside(&at(4)));
        assert!(one > other && other.raises(&one) && one.raises(&other));
        let raised = |mut standing: Standing, by: &Standing| {
            standing.raise(by);
            standing
        };
        let both = raised(one.clone(), &other);
        assert_eq!(both, raised(other.clone(), &one));
        assert_eq!(both, at(3).beside(&at(5)));
        assert!(!one.raises(&both) && !other.raises(&both));
        assert_eq!(raised(at(2), &at(3)), at(3));
        assert_eq!(raised(at(3), &at(2)), at(3));

        // Where none is drawn from another claim than its newest, the
        // greatest is all of them raised together.
        assert!(older.is_drawn_apart() && !at(5).is_drawn_apart());
        assert_eq!(older.computed(), at(5));
    }

    /// Between claims that stand equal, `last` elects by the hash of the
    /// value, not by the value: of two values whose hashes order them the
    /// other way round from their own order, the one with the greater
    /// hash wins, whichever is folded first. One value held by two types
    /// (the natural 3 and the float 3.0) hashes as one, and the narrowest
    /// type wins, whichever is folded first; of the two zeros, `0.0`.
    #[dialog_common::test]
    fn an_equal_standing_ties_by_the_hash_of_the_value() {
        use super::{Cardinality, Edition, Standing, Value};
        let standing = Standing::new(Some((Edition::new(3), [1; 32])));
        let texts: Vec<Value> = (b'a'..=b'z')
            .map(|letter| Value::String(char::from(letter).to_string()))
            .collect();
        let (lesser, greater) = texts
            .iter()
            .flat_map(|a| texts.iter().map(move |b| (a, b)))
            .find(|(a, b)| a < b && a.tiebreak() > b.tiebreak())
            .expect("two letters whose hashes order them the other way");
        assert!(Cardinality::newer(
            (lesser, Some(&standing)),
            (greater, Some(&standing))
        ));
        assert!(!Cardinality::newer(
            (greater, Some(&standing)),
            (lesser, Some(&standing))
        ));
        let claims = [(greater, Some(&standing)), (lesser, Some(&standing))];
        assert_eq!(Cardinality::One.elect(claims), Some(1));
        let claims = [(lesser, Some(&standing)), (greater, Some(&standing))];
        assert_eq!(Cardinality::One.elect(claims), Some(0));

        let (natural, float) = (Value::UnsignedInt(3), Value::Float(3.0));
        assert_eq!(natural.tiebreak(), float.tiebreak());
        for (narrow, wide) in [
            (natural.clone(), float.clone()),
            (Value::UnsignedInt(3), Value::SignedInt(3)),
            (Value::SignedInt(-3), Value::Float(-3.0)),
            (Value::Float(0.0), Value::Float(-0.0)),
        ] {
            assert!(Cardinality::newer(
                (&narrow, Some(&standing)),
                (&wide, Some(&standing))
            ));
            assert!(!Cardinality::newer(
                (&wide, Some(&standing)),
                (&narrow, Some(&standing))
            ));
            let claims = [(&wide, Some(&standing)), (&narrow, Some(&standing))];
            assert_eq!(Cardinality::One.elect(claims), Some(1));
            let claims = [(&narrow, Some(&standing)), (&wide, Some(&standing))];
            assert_eq!(Cardinality::One.elect(claims), Some(0));
        }
    }

    /// The instructions of a batch come in entity then attribute order,
    /// a cell's in the order they were recorded, however the facts were
    /// recorded: the batch the tree is handed is the same from one
    /// process to the next.
    #[dialog_common::test]
    fn it_orders_a_batchs_instructions() {
        use super::{Cardinality, Changes, Instruction, Value};
        let fact = |of: &str, the: &str, is: &str| -> Instruction {
            Instruction::Assert(
                super::Fact {
                    the: the.parse().expect("attribute"),
                    of: of.parse().expect("entity"),
                    is: Value::String(is.into()),
                },
                Cardinality::Many,
            )
        };
        let recorded = || {
            [
                fact("id:b", "stuff/role", "x"),
                fact("id:a", "stuff/role", "y"),
                fact("id:b", "stuff/name", "first"),
                fact("id:a", "stuff/name", "z"),
                fact("id:b", "stuff/name", "second"),
            ]
        };
        let forward: Changes = recorded().into_iter().collect();
        let backward: Changes = recorded().into_iter().rev().collect();
        let cells = |changes: Changes| -> Vec<(String, String, String)> {
            changes
                .into_instructions()
                .into_iter()
                .map(|instruction| {
                    let fact = instruction.fact().clone();
                    let Value::String(is) = fact.is else {
                        panic!("a text value")
                    };
                    (fact.of.to_string(), fact.the.to_string(), is)
                })
                .collect()
        };
        let expected: Vec<(String, String, String)> = [
            ("id:a", "stuff/name", "z"),
            ("id:a", "stuff/role", "y"),
            ("id:b", "stuff/name", "first"),
            ("id:b", "stuff/name", "second"),
            ("id:b", "stuff/role", "x"),
        ]
        .into_iter()
        .map(|(of, the, is)| (of.into(), the.into(), is.into()))
        .collect();
        assert_eq!(cells(forward), expected);
        let mut reversed = cells(backward);
        // Recorded backwards, a cell's two values come in that order.
        reversed.swap(2, 3);
        assert_eq!(reversed, expected);
    }

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;

    fn alice() -> Entity {
        "id:alice".parse().expect("valid entity")
    }
    fn bob() -> Entity {
        "id:bob".parse().expect("valid entity")
    }
    fn name_attr() -> Relation {
        "test/name".parse().expect("valid attribute")
    }
    fn role_attr() -> Relation {
        "test/role".parse().expect("valid attribute")
    }

    /// A batch round-trips through dag-cbor with its retractions and
    /// cardinality-one replacements intact, so a session overlay can be
    /// carried as bytes into another process.
    #[dialog_common::test]
    fn it_round_trips_changes_through_dag_cbor() {
        let mut changes = Changes::new();
        changes.associate(
            name_attr(),
            alice(),
            Value::String("Alice".into()),
            crate::Cardinality::Many,
        );
        changes.associate(
            name_attr(),
            alice(),
            Value::String("Ally".into()),
            crate::Cardinality::Many,
        );
        changes.associate(
            role_attr(),
            alice(),
            Value::String("admin".into()),
            crate::Cardinality::One,
        );
        changes.dissociate(name_attr(), bob(), Value::String("Bob".into()));

        let bytes = serde_ipld_dagcbor::to_vec(&changes).expect("encode changes");
        let decoded: Changes = serde_ipld_dagcbor::from_slice(&bytes).expect("decode changes");

        assert_eq!(decoded, changes);
        let replaced = decoded
            .iter()
            .find(|(entity, attribute, _)| **entity == alice() && **attribute == role_attr())
            .map(|(_, _, change)| change.clone());
        assert_eq!(
            replaced,
            Some(Change::Assert(
                Value::String("admin".into()),
                crate::Cardinality::One
            )),
            "a replacement stays a replacement"
        );
    }

    /// A batch carried as bytes writes the values it was given: an
    /// integer stays an integer, text shaped like a URI stays text, and a
    /// symbol stays a symbol.
    #[dialog_common::test]
    fn it_round_trips_every_value_type_through_dag_cbor() {
        let values = [
            Value::UnsignedInt(5),
            Value::SignedInt(-5),
            Value::String("https://example.com".into()),
            Value::Symbol("person/name".parse().expect("a relation")),
        ];
        for value in values {
            let mut changes = Changes::new();
            changes.associate(name_attr(), alice(), value.clone(), crate::Cardinality::One);
            let bytes = serde_ipld_dagcbor::to_vec(&changes).expect("encode changes");
            let decoded: Changes = serde_ipld_dagcbor::from_slice(&bytes).expect("decode changes");
            let written = decoded
                .iter()
                .map(|(_, _, change)| change.value().clone())
                .next();
            assert_eq!(written, Some(value));
        }
    }

    /// Two `last` writes of one cell in one batch keep the later alone
    /// when the earlier is the cell's only assertion, the earlier being
    /// the claim the later succeeds. With another assertion of the cell
    /// before them every write stays, since the batch's claims stand
    /// equal and the later write may elect either.
    #[dialog_common::test]
    fn it_keeps_the_later_of_two_last_writes_of_a_cell() {
        let mut changes = Changes::new();
        changes.associate(
            role_attr(),
            alice(),
            Value::String("staff".into()),
            crate::Cardinality::Many,
        );
        changes.associate(
            role_attr(),
            alice(),
            Value::String("member".into()),
            crate::Cardinality::One,
        );
        changes.associate(
            role_attr(),
            alice(),
            Value::String("admin".into()),
            crate::Cardinality::One,
        );
        changes.associate(
            role_attr(),
            bob(),
            Value::String("visitor".into()),
            crate::Cardinality::One,
        );
        changes.associate(
            role_attr(),
            bob(),
            Value::String("guest".into()),
            crate::Cardinality::One,
        );

        let of_alice: Vec<Change> = changes
            .iter()
            .filter(|(entity, attribute, _)| **entity == alice() && **attribute == role_attr())
            .map(|(_, _, change)| change.clone())
            .collect();
        assert_eq!(
            of_alice,
            vec![
                Change::Assert(Value::String("staff".into()), crate::Cardinality::Many),
                Change::Assert(Value::String("member".into()), crate::Cardinality::One),
                Change::Assert(Value::String("admin".into()), crate::Cardinality::One),
            ],
            "staff stands at the batch's edition beside member, so admin may elect either: every write is replayed"
        );
        let of_bob: Vec<Change> = changes
            .iter()
            .filter(|(entity, _, _)| **entity == bob())
            .map(|(_, _, change)| change.clone())
            .collect();
        assert_eq!(
            of_bob,
            vec![Change::Assert(
                Value::String("guest".into()),
                crate::Cardinality::One
            )]
        );
    }

    /// Withdrawing the retractions of asserted claims drops exactly
    /// those, in the primary and in a layer: a retraction of another
    /// value stays, an assertion stays, a retraction of a claim the
    /// claims also retract stays, and a cell or layer left empty is
    /// gone.
    #[dialog_common::test]
    fn it_withdraws_the_retractions_of_asserted_claims() {
        let staff = || Value::String("staff".into());
        let guest = || Value::String("guest".into());
        let layer: Entity = "session:state".parse().unwrap();
        let mut changes = Changes::new();
        changes.dissociate(role_attr(), alice(), staff());
        changes.dissociate(role_attr(), alice(), guest());
        changes.associate(role_attr(), alice(), staff(), crate::Cardinality::Many);
        changes.dissociate(role_attr(), bob(), staff());
        changes.dissociate(role_attr(), bob(), guest());
        changes.dissociate_in(layer.clone(), role_attr(), alice(), staff());

        let mut claims = Changes::new();
        claims.associate(role_attr(), alice(), staff(), crate::Cardinality::Many);
        claims.associate(role_attr(), bob(), staff(), crate::Cardinality::Many);
        claims.associate(role_attr(), bob(), guest(), crate::Cardinality::Many);
        claims.dissociate(role_attr(), bob(), guest());
        claims.associate_in(
            layer.clone(),
            role_attr(),
            alice(),
            staff(),
            crate::Cardinality::Many,
        );
        changes.withdraw_retractions(&claims);

        let of_alice: Vec<Change> = changes
            .iter()
            .filter(|(entity, _, _)| **entity == alice())
            .map(|(_, _, change)| change.clone())
            .collect();
        assert_eq!(
            of_alice,
            vec![
                Change::Retract(guest()),
                Change::Assert(staff(), crate::Cardinality::Many),
            ]
        );
        let of_bob: Vec<Change> = changes
            .iter()
            .filter(|(entity, _, _)| **entity == bob())
            .map(|(_, _, change)| change.clone())
            .collect();
        assert_eq!(
            of_bob,
            vec![Change::Retract(guest())],
            "a claim the claims also retract keeps its retraction"
        );
        assert_eq!(changes.iter_in().count(), 0, "the layer is left empty");
    }

    /// A batch an earlier release wrote, whose assertions carry the
    /// pick their attribute was read under, reads with the cardinality
    /// each pick stood for: `all` adds, and every other pick, `top`
    /// with the values it ranked among them, succeeds a claim.
    #[dialog_common::test]
    fn it_reads_the_picks_an_earlier_release_wrote_into_a_batch() {
        let text = |text: &str| serde_json::to_value(Value::String(text.into())).expect("a value");
        let earlier = serde_json::json!({
            "id:alice": {
                "test/name": [
                    { "assert": [text("Alice"), "all:"] },
                    { "assert": [text("Ally"), "last:"] },
                    { "assert": [text("Al"), "max:"] },
                    { "assert": [text("A"), { "top:": [text("A")] }] },
                    { "assert": [text("Alicia"), "all"] }
                ]
            }
        });
        let decoded: Changes = serde_json::from_value(earlier).expect("decode changes");
        let cardinalities: Vec<Cardinality> = decoded
            .iter()
            .filter_map(|(_, _, change)| change.cardinality())
            .collect();
        assert_eq!(
            cardinalities,
            vec![
                Cardinality::Many,
                Cardinality::One,
                Cardinality::One,
                Cardinality::One,
                Cardinality::Many,
            ]
        );
        let written = serde_json::to_value(&decoded).expect("encode changes");
        assert_eq!(written["id:alice"]["test/name"][0]["assert"][1], "many");
        assert_eq!(written["id:alice"]["test/name"][1]["assert"][1], "one");
    }

    /// Staging the same asset twice stages it once, and an asset change
    /// alone makes a batch non-empty without adding any fact.
    #[dialog_common::test]
    fn it_stages_each_asset_once() {
        let mut changes = Changes::new();
        assert!(changes.is_empty());

        changes.import(Asset::new(b"one".to_vec()));
        changes.import(Asset::new(b"one".to_vec()));
        changes.import(Asset::new(b"two".to_vec()));

        assert!(!changes.is_empty());
        assert_eq!(changes.imports().count(), 2);
        assert!(
            changes.into_instructions().is_empty(),
            "asset changes are not facts"
        );
    }

    /// The later of an import and a discard of one asset wins, but naming
    /// stored bytes never displaces an import that carries them.
    #[dialog_common::test]
    fn it_keeps_the_later_change_to_an_asset() {
        let carried = Asset::new(b"one".to_vec());
        let stored = Asset::stored(*carried.hash(), carried.size());

        let mut changes = Changes::new();
        changes.import(carried.clone());
        changes.discard(carried.clone());
        assert_eq!(changes.imports().count(), 0);
        assert_eq!(changes.discards().count(), 1);

        changes.import(carried.clone());
        changes.import(stored);
        let held: Vec<_> = changes.imports().collect();
        assert_eq!(held, vec![&carried], "the carried bytes are kept");
    }

    /// Draining the asset changes leaves the fact changes in place, which is
    /// what the commit path relies on before it turns the facts into
    /// instructions.
    #[dialog_common::test]
    fn it_takes_asset_changes_and_keeps_the_facts() {
        let mut changes = Changes::new();
        changes.associate(
            name_attr(),
            alice(),
            Value::String("Alice".into()),
            crate::Cardinality::Many,
        );
        changes.import(Asset::new(b"avatar".to_vec()));

        let assets = changes.take_assets();
        assert_eq!(
            assets,
            vec![AssetChange::Import(Asset::new(b"avatar".to_vec()))]
        );
        assert_eq!(changes.assets().count(), 0);
        assert_eq!(changes.into_instructions().len(), 1);
    }

    #[dialog_common::test]
    fn it_merges_asset_changes() {
        let mut left = Changes::new();
        left.import(Asset::new(b"one".to_vec()));
        let mut right = Changes::new();
        right.discard(Asset::new(b"one".to_vec()));
        right.import(Asset::new(b"two".to_vec()));

        left.merge(right);
        assert_eq!(left.discards().count(), 1, "the later discard wins");
        assert_eq!(left.imports().count(), 1);
    }

    /// A merge noted with [`Changes::merge_noting`] is undone whole: the
    /// cells it made are gone, the cells it changed hold what they held
    /// (a cardinality-one write that replaced a batch's own claim among
    /// them), in the primary and in a layer, and the assets too, over
    /// two merges undone together.
    #[dialog_common::test]
    fn it_undoes_noted_merges() {
        let layer: Entity = "memory:notes".parse().unwrap();
        let mut batch = Changes::new();
        batch.associate(
            name_attr(),
            alice(),
            Value::String("Alice".into()),
            crate::Cardinality::One,
        );
        batch.associate_in(
            layer.clone(),
            name_attr(),
            alice(),
            Value::String("Noted".into()),
            crate::Cardinality::Many,
        );
        batch.import(Asset::new(b"one".to_vec()));
        let before = batch.clone();

        let mut first = Changes::new();
        first.associate(
            name_attr(),
            alice(),
            Value::String("Alicia".into()),
            crate::Cardinality::One,
        );
        first.associate(
            name_attr(),
            bob(),
            Value::String("Bob".into()),
            crate::Cardinality::Many,
        );
        first.discard(Asset::new(b"one".to_vec()));
        let mut second = Changes::new();
        second.associate_in(
            layer.clone(),
            name_attr(),
            alice(),
            Value::String("Again".into()),
            crate::Cardinality::Many,
        );
        second.associate_in(
            "memory:other".parse().unwrap(),
            name_attr(),
            bob(),
            Value::String("Elsewhere".into()),
            crate::Cardinality::Many,
        );
        second.import(Asset::new(b"two".to_vec()));

        let mut merged = batch.clone();
        merged.merge(first.clone());
        merged.merge(second.clone());
        let mut undo = Undo::default();
        batch.merge_noting(first, &mut undo);
        batch.merge_noting(second, &mut undo);
        assert_eq!(batch, merged, "a noted merge merges as merge does");

        batch.undo(undo);
        assert_eq!(batch, before);
    }

    /// Asserting a batch into another carries its asset changes; retracting
    /// it inverts them, as it inverts its facts.
    #[dialog_common::test]
    fn it_replays_asset_changes_and_inverts_them_on_retract() {
        let mut batch = Changes::new();
        batch.associate(
            name_attr(),
            alice(),
            Value::String("Alice".into()),
            crate::Cardinality::Many,
        );
        batch.import(Asset::new(b"avatar".to_vec()));

        let mut asserted = Changes::new();
        batch.clone().assert(&mut asserted);
        assert_eq!(asserted.imports().count(), 1);

        let mut retracted = Changes::new();
        batch.retract(&mut retracted);
        assert_eq!(retracted.imports().count(), 0);
        assert_eq!(retracted.discards().count(), 1);
        assert_eq!(retracted.into_instructions().len(), 1);
    }

    /// A batch that changes no asset keeps the plain fact-nesting shape, so
    /// a reader that predates assets still decodes it.
    #[dialog_common::test]
    fn it_encodes_a_batch_without_assets_as_the_plain_fact_nesting() {
        let mut changes = Changes::new();
        changes.associate(
            name_attr(),
            alice(),
            Value::String("Alice".into()),
            crate::Cardinality::Many,
        );

        let bytes = serde_ipld_dagcbor::to_vec(&changes).expect("encode changes");
        let facts: Facts = serde_ipld_dagcbor::from_slice(&bytes).expect("decode as fact nesting");
        assert_eq!(facts, changes.facts);

        let decoded: Changes = serde_ipld_dagcbor::from_slice(&bytes).expect("decode changes");
        assert_eq!(decoded, changes);
    }

    /// A batch with asset changes round-trips its facts and its assets,
    /// carried and stored alike, through dag-cbor and JSON.
    #[dialog_common::test]
    fn it_round_trips_assets_through_dag_cbor_and_json() {
        let mut changes = Changes::new();
        changes.associate(
            name_attr(),
            alice(),
            Value::String("Alice".into()),
            crate::Cardinality::Many,
        );
        changes.dissociate(name_attr(), bob(), Value::String("Bob".into()));
        changes.import(Asset::new(b"avatar".to_vec()));
        changes.import(Asset::stored([4u8; 32], 1 << 20));
        changes.discard(Asset::new(vec![0u8, 255, 7]));

        let bytes = serde_ipld_dagcbor::to_vec(&changes).expect("encode changes");
        let decoded: Changes = serde_ipld_dagcbor::from_slice(&bytes).expect("decode changes");
        assert_eq!(decoded, changes);

        let json = serde_json::to_string(&changes).expect("encode changes as json");
        let decoded: Changes = serde_json::from_str(&json).expect("decode changes from json");
        assert_eq!(decoded, changes);
    }

    /// `sort_key` must reproduce the tree's EAV key byte order exactly,
    /// including when a value spills: the tree orders same-`(the, of)` facts
    /// by the spill-FLAGGED type byte leading the value tail, so a bare
    /// (unflagged) type component would order a spilled String (tail `0x83…`)
    /// before an inline UnsignedInt (tail `0x04…`) while the tree does the
    /// opposite, corrupting the k-way merge order.
    #[dialog_common::test]
    fn it_orders_sort_keys_exactly_as_the_tree_orders_keys() {
        let inline_n = dialog_search_tree::Manifest::default().inline_n as usize;
        let facts: Vec<Fact> = vec![
            Value::String("z".repeat(inline_n + 1)), // spilled: tail 0x83…
            Value::UnsignedInt(1),                   // inline: tail 0x04…
            Value::String("abc".into()),             // inline: tail 0x03…
            Value::Float(1.5),                       // inline: tail 0x06…
        ]
        .into_iter()
        .map(|is| Fact {
            the: name_attr(),
            of: alice(),
            is,
        })
        .collect();

        // Both orderings must be built under the SAME manifest: that
        // agreement is the property under test.
        let manifest = Manifest::default();
        let mut by_sort_key = facts.clone();
        by_sort_key.sort_by_key(|fact| sort_key(fact, &manifest));
        let mut by_tree_key = facts;
        by_tree_key.sort_by_key(|fact| crate::EntityKey::from_fact(fact, &manifest).into_key());

        let sorted: Vec<&Value> = by_sort_key.iter().map(|fact| &fact.is).collect();
        let expected: Vec<&Value> = by_tree_key.iter().map(|fact| &fact.is).collect();
        assert_eq!(
            sorted, expected,
            "sort_key order must equal tree key byte order"
        );
    }

    #[dialog_common::test]
    fn it_replays_changes_into_a_target_via_statement_assert() {
        let mut source = Changes::new();
        source.associate(
            name_attr(),
            alice(),
            Value::String("Alice".into()),
            crate::Cardinality::Many,
        );
        source.dissociate(name_attr(), bob(), Value::String("Bob".into()));

        let mut target = Changes::new();
        source.assert(&mut target);

        // Replay produced one Assert + one Retract on `target`.
        let instructions: Vec<_> = target.into_instructions();
        assert_eq!(instructions.len(), 2);
        assert!(
            instructions
                .iter()
                .any(|i| matches!(i, Instruction::Assert(.., crate::Cardinality::Many)))
        );
        assert!(
            instructions
                .iter()
                .any(|i| matches!(i, Instruction::Retract(_)))
        );
    }

    #[dialog_common::test]
    fn it_inverts_changes_under_statement_retract() {
        let mut source = Changes::new();
        source.associate(
            name_attr(),
            alice(),
            Value::String("Alice".into()),
            crate::Cardinality::Many,
        );

        let mut target = Changes::new();
        source.retract(&mut target);

        let instructions: Vec<_> = target.into_instructions();
        assert_eq!(instructions.len(), 1);
        assert!(matches!(instructions[0], Instruction::Retract(_)));
    }

    /// A cell the engine alone wrote is taken as machinery; one an
    /// application also wrote in the batch, before or after, stays the
    /// application's, in the primary and in a layer, through a merge, a
    /// replay, a move into a layer and a share taken out; a batch read
    /// back from its serialized form is the application's.
    #[dialog_common::test]
    fn it_keeps_a_cell_the_engine_alone_wrote_apart() -> anyhow::Result<()> {
        use crate::{Cardinality, Update as _};
        let rule: Entity = "rule:1".parse()?;
        let source: Relation = "dialog.rule/source".parse()?;
        let other: Relation = "dialog.rule/reads".parse()?;
        let layer: Entity = "session:".parse()?;
        let value = || Value::String("v".into());
        let taken = |mut changes: Changes| {
            let machinery = changes.take_machinery();
            (
                machinery.into_instructions().len(),
                changes.into_instructions().len(),
            )
        };

        let mut engine = Changes::new();
        engine.record(source.clone(), rule.clone(), value(), Cardinality::Many);
        engine.record(other.clone(), rule.clone(), value(), Cardinality::Many);
        assert!(engine.records(None, &source, &rule));
        assert_eq!(taken(engine.clone()), (2, 0));

        // The application writes one of the two cells, after or before.
        let mut after = engine.clone();
        after.associate(source.clone(), rule.clone(), value(), Cardinality::Many);
        assert!(!after.records(None, &source, &rule));
        assert_eq!(taken(after), (1, 2));
        let mut before = Changes::new();
        before.associate(source.clone(), rule.clone(), value(), Cardinality::Many);
        before.record(source.clone(), rule.clone(), value(), Cardinality::Many);
        assert!(!before.records(None, &source, &rule));

        // A merge and a replay keep the engine's cells, and an
        // application's cell merged onto one makes it the application's.
        let mut merged = Changes::new();
        merged.merge(engine.clone());
        assert_eq!(taken(merged.clone()), (2, 0));
        let mut application = Changes::new();
        application.associate(other.clone(), rule.clone(), value(), Cardinality::Many);
        merged.merge(application);
        assert_eq!(taken(merged), (1, 2));
        let mut replayed = Changes::new();
        engine.clone().assert(&mut replayed);
        assert_eq!(taken(replayed), (2, 0));

        // Moved into a layer and taken out as its share, the cells stay
        // the engine's; written into the layer by the application, not.
        let mut shared = engine.clone().into_layer(layer.clone());
        assert!(shared.records(Some(&layer), &source, &rule));
        let shares = shared.take_shares();
        assert_eq!(taken(shares[0].1.clone()), (2, 0));
        let mut mixed = engine.clone().into_layer(layer.clone());
        mixed.associate_in(
            layer.clone(),
            source.clone(),
            rule.clone(),
            value(),
            Cardinality::Many,
        );
        let shares = mixed.take_shares();
        assert_eq!(taken(shares[0].1.clone()), (1, 2));

        // A merge noted and undone puts the marks back as they were.
        let mut noted = engine.clone();
        let mut undo = Undo::default();
        let mut application = Changes::new();
        application.associate(source.clone(), rule.clone(), value(), Cardinality::Many);
        noted.merge_noting(application, &mut undo);
        assert!(!noted.records(None, &source, &rule));
        noted.undo(undo);
        assert!(noted.records(None, &source, &rule));

        // A name the engine does not write through a statement, a durable
        // layer's pointer, is not marked though a statement records it.
        let pointer: Relation = "dialog.branch/revision".parse()?;
        let mut recorded = Changes::new();
        recorded.record(pointer.clone(), rule.clone(), value(), Cardinality::One);
        assert!(!recorded.records(None, &pointer, &rule));
        recorded.mark_recorded(None, &pointer, &rule);
        assert!(!recorded.records(None, &pointer, &rule));
        assert_eq!(taken(recorded), (0, 1));

        // Read back from its serialized form, a batch is the application's.
        let bytes = serde_ipld_dagcbor::to_vec(&engine)?;
        let decoded: Changes = serde_ipld_dagcbor::from_slice(&bytes)?;
        assert_eq!(taken(decoded), (0, 2));
        Ok(())
    }
}
