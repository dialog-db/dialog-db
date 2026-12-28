//! Unified type system for the query engine.
//!
//! This module defines the static, derive-friendly user-facing
//! [`Type`] used by [`Term`](crate::Term),
//! [`Equality`](crate::constraint::Equality),
//! [`Premise`](crate::Premise), [`DeductiveRule`](crate::DeductiveRule),
//! and the schema layer.
//!
//! A [`Type`] is the set of admissible value shapes a slot may
//! bind: a [`Primitive`] bitfield (the atomic shapes, plus a
//! `Nothing` bit for set-widened optionality), optionally narrowed
//! by a value-level [`Refinement`]. A value satisfies [`Type`] iff
//! its data type is a member of the primitive set and the
//! refinement (if any) admits the value itself.
//!
//! Type variables (used for compile-time unification of rules)
//! live in the [`unifier`] submodule, never in the user-facing
//! [`Type`]. This split lets the user-facing types derive
//! [`PartialEq`]/[`Eq`]/[`Hash`] cleanly: equivalent rules produce
//! stable hashes regardless of how many anonymous variables they
//! have.

pub mod decimal;
pub mod shape;
pub mod unifier;
pub mod wire;

use crate::constraint::compare::ordering;
use crate::corpus::Entity;
use crate::corpus::Type as ValueType;
use crate::corpus::Value;
use crate::corpus::{decode_value, encode_value_owned};
use crate::pattern::Pattern;
use serde::de::Error as DeError;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use shape::ValueShape;
use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::iter::from_fn;
use std::ops::Deref;
use std::sync::Arc;

/// A bitfield over [`ValueType`] variants plus a `Nothing` bit:
/// the set of admissible primitive shapes.
///
/// Used everywhere a "kind constraint" is needed: type variables
/// declare their constraint as a `Primitive`, formula schemas
/// declare per-variable constraints, and unification intersects
/// them. The `Nothing` bit (position 9) is a synthetic atom with
/// no corresponding [`ValueType`]; it marks an admissible absent
/// value at the row layer.
///
/// The bits are this build's own: nothing writes them. A type is written
/// by the names of its members (see [`wire`]); the bits are only read,
/// from a rule body a release before named types stored.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord, Deserialize)]
#[cfg_attr(test, derive(Serialize))]
pub struct Primitive {
    /// One bit per [`ValueType`] variant (positions 0-8, 10 for a
    /// composite map and 11 for a composite list), plus a `Nothing` bit at
    /// position 9.
    bits: u16,
}

impl Display for Primitive {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        if *self == Self::EMPTY {
            return write!(f, "Never");
        }
        if self.required() == Self::ALL {
            write!(f, "Value")?;
        } else {
            const ATOMS: [ValueType; 13] = [
                ValueType::String,
                ValueType::Boolean,
                ValueType::UnsignedInt,
                ValueType::SignedInt,
                ValueType::Float,
                ValueType::Decimal,
                ValueType::Bytes,
                ValueType::Entity,
                ValueType::Symbol,
                ValueType::Record,
                ValueType::Map,
                ValueType::Tuple,
                ValueType::List,
            ];
            let mut first = true;
            for atom in ATOMS {
                if self.contains(atom) {
                    if !first {
                        write!(f, "|")?;
                    }
                    write!(f, "{atom}")?;
                    first = false;
                }
            }
            if first {
                // Only the Nothing bit is set.
                return write!(f, "Nothing");
            }
        }
        if self.contains_nothing() {
            write!(f, "|Nothing")?;
        }
        Ok(())
    }
}

/// Bit position for the synthetic `Nothing` atom.
const NOTHING_BIT: u16 = 1 << 9;

impl Primitive {
    /// Empty set: no admissible shapes. Rejected at unification
    /// time.
    pub const EMPTY: Self = Self { bits: 0 };

    /// Every concrete [`ValueType`] variant, without `Nothing`.
    /// This is the right default for constraint widening: a
    /// variable that "accepts anything" still demands a Present
    /// value.
    pub const ALL: Self = Self {
        bits: 0b11_1101_1111_1111,
    };

    /// Every shape including the `Nothing` atom: the broadest
    /// possible set, including row-level absence.
    pub const ANY: Self = Self {
        bits: Self::ALL.bits | NOTHING_BIT,
    };

    /// Singleton set containing only the `Nothing` atom.
    pub const NOTHING: Self = Self { bits: NOTHING_BIT };

    /// Numeric primitives: `UnsignedInt`, `SignedInt`, `Float`.
    pub const NUMERIC: Self = Self {
        bits: Self::bit_for(ValueType::UnsignedInt)
            | Self::bit_for(ValueType::SignedInt)
            | Self::bit_for(ValueType::Float),
    };

    /// Every shape but the whole numbers, absence among them: what a
    /// variable is of that reads another as a float, by an `=` of the two.
    /// It takes the other's value and says nothing of the other's type, so
    /// type inference does not tie the two: a quotient reads its operands
    /// through one, and an operand is read as it is everywhere else.
    pub const FRACTIONAL: Self = Self {
        bits: Self::ANY.bits
            & !(Self::bit_for(ValueType::UnsignedInt) | Self::bit_for(ValueType::SignedInt)),
    };

    /// All stored numbers, including exact decimals. The machine
    /// arithmetic schemes keep their original NUMERIC bound.
    pub const NUMBERS: Self = Self {
        bits: Self::NUMERIC.bits | Self::bit_for(ValueType::Decimal),
    };

    /// The numeric primitives a result that may be negative or have a
    /// fraction can take: `SignedInt`, `Float`. The bound of a formula
    /// output declared signed (`math/difference`'s `is`): a natural
    /// minus a natural is an integer.
    pub const SIGNED_NUMERIC: Self = Self {
        bits: Self::bit_for(ValueType::SignedInt) | Self::bit_for(ValueType::Float),
    };

    /// String-like primitives: `String`, `Symbol`.
    pub const STRING_LIKE: Self = Self {
        bits: Self::bit_for(ValueType::String) | Self::bit_for(ValueType::Symbol),
    };

    /// Textual primitives: the types whose values have a lexical
    /// form a prefix predicate can range over — strings, symbols
    /// (attribute names), and entities (URIs). The bound for
    /// `starts-with`-style predicates: one predicate over TEXTUAL
    /// instead of per-type variants, with each member's lexical
    /// grammar deciding whether a given prefix can match it at all.
    pub const TEXTUAL: Self = Self {
        bits: Self::STRING_LIKE.bits | Self::bit_for(ValueType::Entity),
    };

    /// Comparable primitives: numeric, string-like, entity, bytes.
    pub const COMPARABLE: Self = Self {
        bits: Self::NUMBERS.bits
            | Self::STRING_LIKE.bits
            | Self::bit_for(ValueType::Entity)
            | Self::bit_for(ValueType::Bytes),
    };

    /// Construct a singleton set from a single `ValueType`.
    pub const fn singleton(vt: ValueType) -> Self {
        Self {
            bits: Self::bit_for(vt),
        }
    }

    /// Bitfield position for a `ValueType` variant. Stable across
    /// builds so serialization round-trips.
    const fn bit_for(vt: ValueType) -> u16 {
        match vt {
            ValueType::String => 1 << 0,
            ValueType::Boolean => 1 << 1,
            ValueType::UnsignedInt => 1 << 2,
            ValueType::SignedInt => 1 << 3,
            ValueType::Float => 1 << 4,
            ValueType::Bytes => 1 << 5,
            ValueType::Entity => 1 << 6,
            ValueType::Symbol => 1 << 7,
            ValueType::Record => 1 << 8,
            // Position 9 is the `Nothing` atom. A composite is a map, a
            // tuple or a list, as a number is one of three; a record is a member of
            // the map's, as a sized number type is of its storage type's.
            ValueType::Map | ValueType::CompositeRecord => 1 << 10,
            ValueType::Tuple => 1 << 11,
            ValueType::List => 1 << 13,
            ValueType::Composite => (1 << 10) | (1 << 11) | (1 << 13),
            // Any number, including exact decimals.
            ValueType::Number => (1 << 2) | (1 << 3) | (1 << 4) | (1 << 12),
            ValueType::Decimal | ValueType::DecimalPlaces(_) => 1 << 12,
            // A sized number type is a member of its storage type.
            ValueType::U8 | ValueType::U16 | ValueType::U32 | ValueType::U64 | ValueType::U128 => {
                1 << 2
            }
            ValueType::I8 | ValueType::I16 | ValueType::I32 | ValueType::I64 | ValueType::I128 => {
                1 << 3
            }
        }
    }

    /// Returns `true` iff this set has no members.
    pub fn is_empty(self) -> bool {
        self.bits == 0
    }

    /// Returns `true` iff `vt` is a member of this set.
    pub fn contains(self, vt: ValueType) -> bool {
        (self.bits & Self::bit_for(vt)) != 0
    }

    /// Returns `true` iff the `Nothing` atom is a member.
    pub fn contains_nothing(self) -> bool {
        (self.bits & NOTHING_BIT) != 0
    }

    /// Returns a copy of this set with the `Nothing` atom removed,
    /// leaving only the present-value shapes it admits.
    pub fn required(self) -> Self {
        Self {
            bits: self.bits & !NOTHING_BIT,
        }
    }

    /// Set intersection. Returns `None` iff the result is empty.
    pub fn intersect(self, other: Self) -> Option<Self> {
        let merged = Self {
            bits: self.bits & other.bits,
        };
        if merged.is_empty() {
            None
        } else {
            Some(merged)
        }
    }

    /// The values both sets hold, where a number type is the set of
    /// numbers it holds: a natural is an integer, and a whole float is
    /// an integer, so naturals meet integers and floats as naturals, and
    /// integers meet floats as integers. Two sets whose number types
    /// overlap, or one with no number type, meet as
    /// [`Self::intersect`] meets them. `None` iff no value is in both.
    ///
    /// This is the meet of the values one variable reads, joined or tied
    /// by `=`. A formula scheme's bounds keep [`Self::intersect`], whose
    /// number types are disjoint.
    pub fn meet_values(self, other: Self) -> Option<Self> {
        let left = self.bits & Self::NUMERIC.bits;
        let right = other.bits & Self::NUMERIC.bits;
        if left == 0 || right == 0 || left & right != 0 {
            return self.intersect(other);
        }
        // Narrowest first: each number type holds the values of every
        // type before it, so a number type of one side is in the meet
        // when the other side holds it or a wider type.
        const RANKED: [ValueType; 3] = [
            ValueType::UnsignedInt,
            ValueType::SignedInt,
            ValueType::Float,
        ];
        let mut bits = self.bits & other.bits;
        for (at, number) in RANKED.iter().enumerate() {
            let bit = Self::bit_for(*number);
            let other_side = match (left & bit != 0, right & bit != 0) {
                (true, _) => right,
                (_, true) => left,
                _ => continue,
            };
            if RANKED[at..]
                .iter()
                .any(|wider| other_side & Self::bit_for(*wider) != 0)
            {
                bits |= bit;
            }
        }
        let met = Self { bits };
        (!met.is_empty()).then_some(met)
    }

    /// This set without the members of `other`. May be empty.
    pub fn without(self, other: Self) -> Self {
        Self {
            bits: self.bits & !other.bits,
        }
    }

    /// Set union. Always non-empty if either input is.
    pub fn union(self, other: Self) -> Self {
        Self {
            bits: self.bits | other.bits,
        }
    }

    /// Returns `true` iff `self` is a (non-strict) superset of `other`.
    pub fn includes(self, other: Self) -> bool {
        (self.bits & other.bits) == other.bits
    }

    /// If this set has exactly one `ValueType` member (and nothing
    /// else, not even `Nothing`), return it. A `Nothing`-only set
    /// returns `None`; it has no `ValueType`.
    pub fn as_singleton(self) -> Option<ValueType> {
        if self.bits.count_ones() != 1 {
            return None;
        }
        let pos = self.bits.trailing_zeros();
        value_type_for_bit(pos)
    }

    /// Iterate the [`ValueType`] members in discriminant order.
    /// Does **not** yield the `Nothing` atom.
    pub fn iter(self) -> impl Iterator<Item = ValueType> {
        set_bits(self.bits & !NOTHING_BIT).filter_map(value_type_for_bit)
    }
}

// Walk only the members present, in ascending order. Most fields have
// one primitive and no views.
fn set_bits(mut bits: u16) -> impl Iterator<Item = u32> {
    from_fn(move || {
        if bits == 0 {
            return None;
        }
        let index = bits.trailing_zeros();
        bits &= bits - 1;
        Some(index)
    })
}

fn value_type_for_bit(pos: u32) -> Option<ValueType> {
    Some(match pos {
        0 => ValueType::String,
        1 => ValueType::Boolean,
        2 => ValueType::UnsignedInt,
        3 => ValueType::SignedInt,
        4 => ValueType::Float,
        5 => ValueType::Bytes,
        6 => ValueType::Entity,
        7 => ValueType::Symbol,
        8 => ValueType::Record,
        // 9 is the `Nothing` atom, which no value type is.
        10 => ValueType::Map,
        11 => ValueType::Tuple,
        12 => ValueType::Decimal,
        13 => ValueType::List,
        _ => return None,
    })
}

impl From<ValueType> for Primitive {
    fn from(vt: ValueType) -> Self {
        Self::singleton(vt)
    }
}

impl From<ValueType> for Type {
    /// A sized number type is any number read through the view: its
    /// membership is every number type, so views over different storage
    /// types meet (`natural:16` and `integer:8` read 0 to 127), and the view filters.
    fn from(vt: ValueType) -> Self {
        if vt.is_view() {
            return Type::Refined(Primitive::NUMBERS, Refinement::view(vt));
        }
        Type::Primitive(Primitive::singleton(vt))
    }
}

impl From<Primitive> for Type {
    fn from(primitive: Primitive) -> Self {
        Type::Primitive(primitive)
    }
}

impl Display for Type {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        match self {
            Type::Primitive(p) => write!(f, "{p}"),
            Type::Refined(p, r) => write!(f, "{p}[{r}]"),
        }
    }
}

/// Schema-layer type: the set of admissible value shapes a slot
/// can bind.
///
/// A [`Type`] is a [`Primitive`] bitfield carrying atomic
/// [`ValueType`] bits plus an optional `Nothing` atom (row-level
/// absence), optionally narrowed by a value-level [`Refinement`].
///
/// `Type` is fully static: no type variables, no allocation
/// state. Deriving [`PartialEq`]/[`Eq`]/[`Hash`] is safe and
/// produces stable values for equivalent types.
///
/// A type is written by its stable names, not by the lattice's bits: the
/// spelling of [`wire`], which a stored rule body, and so a rule's
/// identity, holds. See [`wire`] for the spelling, and for the earlier
/// derived spelling, which is still read.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Type {
    /// Pure primitive membership set.
    Primitive(Primitive),
    /// Primitive set narrowed by a [`Refinement`] on the *values*
    /// of the member types — not just which types are admitted, but
    /// which of their inhabitants. Produced by refinement
    /// predicates (`starts-with`); consumed by scan-range pushdown
    /// and, like every kind, by [`Type::admits`] at the data
    /// boundary.
    Refined(Primitive, Refinement),
}

/// Opaque identity of a concept an entity must conform to — the
/// concept's content-derived entity URI (`concept:{hash}`).
///
/// Deliberately opaque on the lattice: subsumption *between*
/// concepts (attribute-set inclusion) needs their descriptors,
/// which the lattice does not carry. The analyzer canonicalizes
/// conformance sets against the registry before refinements enter
/// unification; the lattice orders them by plain set inclusion.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ConceptRef(pub String);

impl Display for ConceptRef {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(f, "{}", self.0)
    }
}

pub use crate::corpus::NameShape;

/// A value-level constraint layered onto a primitive membership
/// set. The meet of two refinements is their conjunction (both
/// constraints), the join their weakest common implication — see
/// [`Refinement::meet`] and [`Refinement::join`].
///
/// Seven constraints exist: a lexical prefix over the TEXTUAL kinds,
/// a conformance set over Entity — the value must satisfy a
/// concept-typed field's target concepts — an interval over the
/// COMPARABLE kinds proved by the comparison predicates, a name
/// shape over Symbol — the attribute's name half must be a symbol
/// or a position — the sized number types a number is read through,
/// a listing over Entity — the value is one of those listed — and the
/// shapes of a map, a tuple or a list.
///
/// Invariant: never empty (a refinement that constrains nothing is no
/// refinement; the constructors collapse it to an unrefined type).
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord, Deserialize)]
#[cfg_attr(test, derive(Serialize))]
pub struct Refinement {
    /// Lexical prefix every admitted value must begin with.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
    /// Concepts the value's entity must conform to — all of them
    /// (the meet unions this set). Carried as *information*: an
    /// entity's conformance is not a property of the scalar (it is
    /// "facts exist"), so enforcement is structural — the analyzer
    /// conjoins the target concept's premises on the field — while
    /// this set feeds inclusion ordering, demand covers, and
    /// diagnostics.
    #[serde(default, skip_serializing_if = "Conformance::is_unconstrained")]
    pub conforms: Conformance,
    /// An interval the value lies within: proved by a comparison
    /// predicate, or written in the type by its author. Carried as
    /// *information*, like `conforms`: [`Refinement::admits`] does not
    /// check it, since a read asks that of each value before it elects one.
    /// The premise that states it checks the value elected, the comparison
    /// or the type predicate ([`TypeOf`](crate::constraint::TypeOf)), and a
    /// bound written on a variable is made a type predicate when its rule
    /// compiles ([`stated`](crate::stated)). This feeds the scan-range
    /// pushdown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval: Option<Box<Interval>>,
    /// Shape every admitted attribute's name half must have. Unlike
    /// conformance this is row-checkable: the shape is decided by
    /// the attribute string alone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name_shape: Option<NameShape>,
    /// sized number types (`natural:8` .. `integer:128`) the value is read through,
    /// all of them: a row is read through each, which filters what is
    /// out of its range, and is
    /// admitted when each holds what it reads. The meet unions the set
    /// (a `natural:16` field joined with an `integer:8` one reads 0 to 127), and a
    /// view another in the set nests in is dropped.
    #[serde(default, skip_serializing_if = "Views::is_empty")]
    pub views: Views,
    /// What the value is one of ([`Among`]): the entities of a listing, or
    /// the values of a shape. Checked on each row, so what is not among them
    /// is passed over before a value is elected, as a value of another type
    /// is.
    ///
    /// No release wrote it in the derived spelling, which does not read it.
    /// Shared, since a plan clones its types with its terms.
    #[serde(skip)]
    pub among: Option<Arc<Among>>,
}

/// Which values of its types a refined type holds ([`Refinement::among`]).
/// No entity has a shape, so a type holds one of the two, behind one pointer.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Among {
    /// The entities listed: a listing of cases, written on a variable. The
    /// meet intersects two listings, and one that admits nothing is no type.
    Entities(BTreeSet<Entity>),
    /// The values of every one of these shapes: what a rule takes them apart
    /// by. The rule's own premises say it, so it is never written.
    Shapes(BTreeSet<Arc<ValueShape>>),
}

impl Among {
    fn admits(&self, value: &Value) -> bool {
        match self {
            Among::Entities(listed) => {
                matches!(value, Value::Entity(entity) if listed.contains(entity))
            }
            Among::Shapes(shapes) => shapes.iter().all(|shape| shape.admits(value)),
        }
    }

    /// What is in both: `None` where nothing is.
    fn meet(&self, other: &Self) -> Option<Self> {
        match (self, other) {
            (Among::Entities(a), Among::Entities(b)) => {
                let shared: BTreeSet<Entity> = a.intersection(b).cloned().collect();
                (!shared.is_empty()).then_some(Among::Entities(shared))
            }
            (Among::Shapes(a), Among::Shapes(b)) => {
                Some(Among::Shapes(a.union(b).cloned().collect()))
            }
            _ => None,
        }
    }

    /// What holds everything in either: `None` where that is not said.
    fn join(&self, other: &Self) -> Option<Self> {
        match (self, other) {
            (Among::Entities(a), Among::Entities(b)) => {
                Some(Among::Entities(a.union(b).cloned().collect()))
            }
            (Among::Shapes(a), Among::Shapes(b)) => {
                Some(a.intersection(b).cloned().collect::<BTreeSet<_>>())
                    .filter(|shared| !shared.is_empty())
                    .map(Among::Shapes)
            }
            _ => None,
        }
    }

    /// Whether everything in `other` is in this.
    fn holds(&self, other: &Self) -> bool {
        match (self, other) {
            (Among::Entities(a), Among::Entities(b)) => b.is_subset(a),
            (Among::Shapes(a), Among::Shapes(b)) => a.is_subset(b),
            _ => false,
        }
    }
}

/// The concepts a value's entity must conform to
/// ([`Refinement::conforms`]), read as the set it holds.
///
/// A plan moves a refinement with each term it types, and few name a
/// concept: the set is kept beside the refinement rather than in it, and
/// an empty one is always `None`, so equal sets are equal.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord, Deserialize)]
#[cfg_attr(test, derive(Serialize), serde(into = "BTreeSet<ConceptRef>"))]
#[serde(from = "BTreeSet<ConceptRef>")]
pub struct Conformance(Option<Arc<BTreeSet<ConceptRef>>>);

impl Conformance {
    /// Adds `concept` to the concepts conformed to.
    fn insert(&mut self, concept: ConceptRef) {
        Arc::make_mut(self.0.get_or_insert_default()).insert(concept);
    }

    #[cfg(test)]
    fn is_unconstrained(&self) -> bool {
        self.0.is_none()
    }
}

impl Deref for Conformance {
    type Target = BTreeSet<ConceptRef>;

    fn deref(&self) -> &BTreeSet<ConceptRef> {
        static NONE: BTreeSet<ConceptRef> = BTreeSet::new();
        self.0.as_deref().unwrap_or(&NONE)
    }
}

impl From<BTreeSet<ConceptRef>> for Conformance {
    fn from(concepts: BTreeSet<ConceptRef>) -> Self {
        Self((!concepts.is_empty()).then(|| Arc::new(concepts)))
    }
}

impl From<Conformance> for BTreeSet<ConceptRef> {
    fn from(conformance: Conformance) -> Self {
        conformance.0.map(Arc::unwrap_or_clone).unwrap_or_default()
    }
}

impl FromIterator<ConceptRef> for Conformance {
    fn from_iter<I: IntoIterator<Item = ConceptRef>>(concepts: I) -> Self {
        concepts.into_iter().collect::<BTreeSet<_>>().into()
    }
}

/// A set of sized number types (`natural:8` .. `integer:128`), one bit each, so a
/// refinement carrying them stays small.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Views {
    // The low ten bits hold sized views. One more marks the scale
    // present, so even u32::MAX is distinct from an absent scale. Byte
    // alignment keeps Views in the space beside the other refinement tags.
    bits: u16,
    scale: [u8; 4],
}

impl Views {
    const SCALED: u16 = 1 << 12;

    fn places(&self) -> Option<u32> {
        (self.bits & Self::SCALED != 0).then(|| u32::from_be_bytes(self.scale))
    }
    fn bit(view: ValueType) -> u16 {
        debug_assert!(view.is_view());
        1 << (u8::from(view) - u8::from(ValueType::U8))
    }

    /// Whether the set holds no view.
    pub fn is_empty(&self) -> bool {
        self.bits == 0
    }

    /// Every sized number type, in type order: what a set can hold.
    const SIZED: [ValueType; 10] = [
        ValueType::U8,
        ValueType::U16,
        ValueType::U32,
        ValueType::U64,
        ValueType::U128,
        ValueType::I8,
        ValueType::I16,
        ValueType::I32,
        ValueType::I64,
        ValueType::I128,
    ];

    /// The views, in type order. It walks the sized number types alone,
    /// not every type, so a refinement's check costs what the set holds
    /// however many other types there are.
    pub fn iter(&self) -> impl Iterator<Item = ValueType> + '_ {
        set_bits(self.bits & (Self::SCALED - 1))
            .map(|index| Self::SIZED[index as usize])
            .chain(self.places().map(ValueType::DecimalPlaces))
    }
}

impl FromIterator<ValueType> for Views {
    fn from_iter<I: IntoIterator<Item = ValueType>>(views: I) -> Self {
        let mut set = Self::default();
        for view in views {
            if let ValueType::DecimalPlaces(scale) = view {
                set.scale = set
                    .places()
                    .map_or(scale, |old| old.min(scale))
                    .to_be_bytes();
                set.bits |= Self::SCALED;
            } else {
                set.bits |= Self::bit(view);
            }
        }
        set
    }
}

impl Serialize for Views {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.iter())
    }
}

impl<'de> Deserialize<'de> for Views {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let views = Vec::<ValueType>::deserialize(deserializer)?;
        // An earlier release's sized float is read as `float:`, which is no
        // view of what the type holds.
        let views = views.into_iter().filter(|view| *view != ValueType::Float);
        views
            .map(|view| {
                view.is_view().then_some(view).ok_or_else(|| {
                    DeError::custom(format!("`{}` is not a sized number type", view.uri()))
                })
            })
            .collect()
    }
}

/// An interval over COMPARABLE values, proved by comparison predicates
/// on a variable: at most one lower and one upper bound.
///
/// Each bound records its LITERAL's own type. A NUMERIC comparison
/// adapts its literal to each row's type, so a bound typed
/// `UnsignedInt` still admits floats, and the two bounds of one interval
/// may be numbers of different types; consumers that cannot honor
/// that (the scan pushdown) must gate on the variable's kind being
/// exactly one comparable type and adapt the bound, as the comparison
/// would.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Deserialize)]
#[serde(from = "StoredInterval")]
pub struct Interval {
    /// The lower bound, if one was proved.
    pub lower: Option<IntervalBound>,
    /// The upper bound, if one was proved.
    pub upper: Option<IntervalBound>,
}

/// One side of an [`Interval`]: the bound value's type, its
/// order-preserving encoding (see `dialog_corpus::encode_value_owned`) and
/// whether the bound itself is admitted.
///
/// The encoding keeps the type lattice `Eq`/`Ord`/`Hash`, which a raw
/// `Value` would not, floats being only partially ordered.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct IntervalBound {
    /// The type the bound literal was written in.
    pub value_type: ValueType,
    /// The bound value's order-preserving encoding.
    pub encoded: Vec<u8>,
    /// Whether the bound is inclusive (`>=`/`<=`) rather than strict.
    pub inclusive: bool,
}

/// An [`Interval`]'s bounds as values ([`Interval::bounds`]).
pub(crate) struct Bounds {
    lower: Option<BoundRead>,
    upper: Option<BoundRead>,
}

/// One side of [`Bounds`].
struct BoundRead {
    /// The type the bound was written in.
    shape: ValueType,
    /// The bound, `None` where its encoding holds no value: nothing lies
    /// within it.
    bound: Option<Value>,
    /// The bound as a float, where it is one or a whole number below 2^53:
    /// what a float is compared with, adapted once and not for each value.
    float: Option<f64>,
    inclusive: bool,
}

impl BoundRead {
    fn new(shape: ValueType, bound: Option<Value>, inclusive: bool) -> Self {
        // Below 2^53 every whole number is a float, which this asks without
        // the conversion of 128 bits that a wider one takes.
        let small = |whole: i64| (whole.unsigned_abs() < 1 << 53).then_some(whole as f64);
        let float = match &bound {
            Some(Value::Float(float)) => Some(*float),
            Some(Value::UnsignedInt(whole)) => i64::try_from(*whole).ok().and_then(small),
            Some(Value::SignedInt(whole)) => i64::try_from(*whole).ok().and_then(small),
            _ => None,
        };
        Self {
            shape,
            bound,
            float,
            inclusive,
        }
    }

    /// Whether `value` lies within this side, `outside` being how a value
    /// past it is ordered with it.
    #[inline(always)]
    fn holds(&self, value: &Value, outside: Ordering) -> bool {
        let order = match (value, self.float, &self.bound) {
            (Value::Float(value), Some(bound), _) => value.partial_cmp(&bound),
            (value, _, Some(bound)) => ordering(value, false, bound, true),
            (_, _, None) => None,
        };
        match order {
            Some(Ordering::Equal) => self.inclusive,
            Some(order) => order != outside,
            // Of one shape, and no order: a NaN is within no bound.
            None => {
                let shape = value.data_type();
                shape != self.shape && !(shape.is_number() && self.shape.is_number())
            }
        }
    }
}

impl Bounds {
    /// Whether `value` lies within both, a value that a side can not be
    /// ordered with being within it.
    #[inline(always)]
    pub(crate) fn hold(&self, value: &Value) -> bool {
        self.lower
            .as_ref()
            .is_none_or(|side| side.holds(value, Ordering::Less))
            && self
                .upper
                .as_ref()
                .is_none_or(|side| side.holds(value, Ordering::Greater))
    }
}

/// An interval as a release before named types stored it, its two bounds
/// under one type.
#[derive(Deserialize)]
#[cfg_attr(test, derive(Serialize))]
struct StoredInterval {
    value_type: ValueType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    lower: Option<StoredBound>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    upper: Option<StoredBound>,
}

/// One side of a [`StoredInterval`].
#[derive(Deserialize)]
#[cfg_attr(test, derive(Serialize))]
struct StoredBound {
    encoded: Vec<u8>,
    inclusive: bool,
}

impl From<StoredInterval> for Interval {
    fn from(stored: StoredInterval) -> Self {
        let bound = |side: Option<StoredBound>| {
            side.map(|StoredBound { encoded, inclusive }| IntervalBound {
                value_type: stored.value_type,
                encoded,
                inclusive,
            })
        };
        Interval {
            lower: bound(stored.lower),
            upper: bound(stored.upper),
        }
    }
}

#[cfg(test)]
impl Serialize for Interval {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut value_type = None;
        let mut stored = |side: &Option<IntervalBound>| {
            side.clone().map(|bound| {
                let known = *value_type.get_or_insert(bound.value_type);
                assert_eq!(
                    known, bound.value_type,
                    "that release had one type for both"
                );
                StoredBound {
                    encoded: bound.encoded,
                    inclusive: bound.inclusive,
                }
            })
        };
        let (lower, upper) = (stored(&self.lower), stored(&self.upper));
        StoredInterval {
            value_type: value_type.expect("an interval has a bound"),
            lower,
            upper,
        }
        .serialize(serializer)
    }
}

impl IntervalBound {
    /// The value this bound was written as.
    pub fn value(&self) -> Option<Value> {
        match decode_value(self.value_type, &self.encoded) {
            Some((value, [])) => Some(value),
            _ => None,
        }
    }

    /// How the bounded value orders against `other`'s: two numbers by
    /// value, whatever their types, two values of one type by their
    /// encoding, and any other two by their type, as no value lies within
    /// both. The order is total, so whichever of several bounds is picked by
    /// it does not follow the order they are met in.
    fn order(&self, other: &IntervalBound) -> Ordering {
        self.value()
            .zip(other.value())
            .and_then(|(value, with)| value.cmp_number(&with))
            .unwrap_or_else(|| {
                (self.value_type, &self.encoded).cmp(&(other.value_type, &other.encoded))
            })
    }
}

/// Whether `literal` bounds nothing on its side: the infinity at the end
/// of it, `inf` above or `-inf` below. Every number lies on that side of
/// it, an infinity of that sign included under `<=`/`>=` and every other
/// number under `<`/`>`, so such a bound is no bound. No body spells one: the
/// strict bound of a float type, which would hold back the infinity alone, is
/// written with a comparison.
pub(crate) fn unbounding(literal: &Value, lower: bool) -> bool {
    matches!(literal, Value::Float(float)
        if float.is_infinite() && float.is_sign_negative() == lower)
}

impl Interval {
    /// Whether `value`, one a type with this interval reads, lies within
    /// it. A bound speaks of the values it can be ordered with, a number of
    /// every number and a text of texts, and holds back no value of another
    /// member of the type. NaN lies within no bound.
    ///
    /// With `floats`, the value was read as a float, so a bound is the float
    /// nearest it, as a number written into a comparison is.
    pub(crate) fn holds(&self, value: &Value, floats: bool) -> bool {
        self.bounds(floats).hold(value)
    }

    /// The bounds, read once to be asked of many values: what
    /// [`holds`](Self::holds) asks of one.
    pub(crate) fn bounds(&self, floats: bool) -> Bounds {
        let read = |side: &IntervalBound| {
            let mut bound = side.value();
            if floats
                && let Some(near) = bound
                    .as_ref()
                    .and_then(|bound| bound.clone().viewed_as(ValueType::Float))
                && matches!(near, Value::Float(float) if float.is_finite())
            {
                bound = Some(near);
            }
            BoundRead::new(side.value_type, bound, side.inclusive)
        };
        Bounds {
            lower: self.lower.as_ref().map(read),
            upper: self.upper.as_ref().map(read),
        }
    }

    /// This interval without a bound at the infinity that ends its side
    /// (see [`unbounding`]): `{int} <= inf` is `{int}`. `None` when no
    /// bound is left. An infinity at the other end, `>= inf` or `< -inf`,
    /// is a bound, and is kept.
    fn without_unbounding(self) -> Option<Interval> {
        let open = |bound: &IntervalBound, lower: bool| {
            bound
                .value()
                .is_some_and(|literal| unbounding(&literal, lower))
        };
        let lower = self.lower.filter(|bound| !open(bound, true));
        let upper = self.upper.filter(|bound| !open(bound, false));
        (lower.is_some() || upper.is_some()).then_some(Interval { lower, upper })
    }

    /// The interval a single comparison proves: one bound of one side.
    fn bound(bound: IntervalBound, lower: bool) -> Interval {
        let (lower, upper) = match lower {
            true => (Some(bound), None),
            false => (None, Some(bound)),
        };
        Interval { lower, upper }
    }

    /// Meet: the conjunction. The higher lower bound and the lower upper
    /// bound win, numbers compared by value whatever their types, so the
    /// natural 4 and the integer -4 bound from above as -4 does.
    ///
    /// Each side of the meet is one of the bounds met, picked by a total
    /// order: intervals met in any order, and any number of times, meet in
    /// one interval, and typing a rule, which meets intervals until nothing
    /// narrows, ends.
    fn meet(&self, other: &Interval) -> Interval {
        let side = |a: &Option<IntervalBound>, b: &Option<IntervalBound>, prefer| match (a, b) {
            (Some(a), Some(b)) => Some(pick(a, b, prefer, true)),
            (Some(bound), None) | (None, Some(bound)) => Some(bound.clone()),
            (None, None) => None,
        };
        Interval {
            lower: side(&self.lower, &other.lower, Ordering::Greater),
            upper: side(&self.upper, &other.upper, Ordering::Less),
        }
    }

    /// Join: the weakest interval both sides imply, the convex hull. Two
    /// bounds of different types share none.
    fn join(&self, other: &Interval) -> Option<Interval> {
        let side = |a: &Option<IntervalBound>, b: &Option<IntervalBound>, prefer| match (a, b) {
            (Some(a), Some(b)) if a.value_type == b.value_type => Some(pick(a, b, prefer, false)),
            _ => None,
        };
        let lower = side(&self.lower, &other.lower, Ordering::Less);
        let upper = side(&self.upper, &other.upper, Ordering::Greater);
        (lower.is_some() || upper.is_some()).then_some(Interval { lower, upper })
    }

    /// True when `other` implies `self`: `other`'s bounds sit within
    /// `self`'s. Conservative (bounds of different types are treated as
    /// unrelated), which only weakens subsumption, never soundness.
    fn implied_by(&self, other: &Interval) -> bool {
        let implied = |a: &Option<IntervalBound>, b: &Option<IntervalBound>, wider| match (a, b) {
            (Some(a), Some(b)) => {
                a.value_type == b.value_type
                    && match a.encoded.cmp(&b.encoded) {
                        Ordering::Equal => a.inclusive || !b.inclusive,
                        order => order == wider,
                    }
            }
            (Some(_), None) => false,
            (None, _) => true,
        };
        implied(&self.lower, &other.lower, Ordering::Less)
            && implied(&self.upper, &other.upper, Ordering::Greater)
    }
}

/// Of two same-side bounds, the one that wins `prefer` (for a meet: the
/// greater lower bound / the lesser upper bound; reversed for a join). Two
/// at one value resolve by inclusivity: a meet (`strict`) admits the bound
/// only if BOTH sides do; a join admits it if EITHER does. Of two numbers of
/// different types at one value the lesser type is kept, so the pick is one
/// whichever comes first.
fn pick(a: &IntervalBound, b: &IntervalBound, prefer: Ordering, strict: bool) -> IntervalBound {
    match a.order(b) {
        Ordering::Equal => {
            let kept = a.min(b);
            IntervalBound {
                inclusive: if strict {
                    a.inclusive && b.inclusive
                } else {
                    a.inclusive || b.inclusive
                },
                ..kept.clone()
            }
        }
        ordering if ordering == prefer => a.clone(),
        _ => b.clone(),
    }
}

impl Refinement {
    /// A prefix-only refinement.
    fn prefix(prefix: String) -> Refinement {
        Refinement {
            prefix: Some(prefix),
            ..Refinement::default()
        }
    }

    /// An interval-only refinement.
    fn interval(interval: Interval) -> Refinement {
        Refinement {
            // Boxed: the interval's bounds would otherwise dominate the
            // size of every `Type` (and every error carrying one).
            interval: Some(Box::new(interval)),
            ..Refinement::default()
        }
    }

    /// A name-shape-only refinement.
    fn name_shape(shape: NameShape) -> Refinement {
        Refinement {
            name_shape: Some(shape),
            ..Refinement::default()
        }
    }

    fn view(view: ValueType) -> Refinement {
        Refinement {
            views: Views::from_iter([view]),
            ..Refinement::default()
        }
    }

    /// A listing-only refinement.
    fn among(listed: BTreeSet<Entity>) -> Refinement {
        Refinement {
            among: Some(Arc::new(Among::Entities(listed))),
            ..Refinement::default()
        }
    }

    /// `views` without the ones another in the set nests in: reading
    /// through `natural:8` already holds whatever `natural:16` would.
    fn narrowest(views: impl IntoIterator<Item = ValueType>) -> Views {
        let views: Views = views.into_iter().collect();
        views
            .iter()
            .filter(|view| {
                !views
                    .iter()
                    .any(|other| other != *view && other.nests_in(*view))
            })
            .collect()
    }

    /// True when the refinement constrains nothing — the shape the
    /// constructors collapse to an unrefined type.
    fn is_empty(&self) -> bool {
        self.prefix.is_none()
            && self.conforms.is_empty()
            && self.interval.is_none()
            && self.name_shape.is_none()
            && self.views.is_empty()
            && self.among.is_none()
    }

    /// Meet: the conjunction of both constraints. Two prefixes are
    /// jointly satisfiable iff one extends the other (the meet is
    /// the longer; disjoint prefixes admit nothing); conformance
    /// sets union — the value must satisfy both sides' concepts;
    /// intervals intersect, numbers of different types by value; listings intersect, and two that
    /// share no entity admit nothing; name shapes must agree (an
    /// attribute name is a symbol or a position, never both, so
    /// conflicting shapes admit nothing).
    fn meet(&self, other: &Refinement) -> Option<Refinement> {
        let prefix = match (&self.prefix, &other.prefix) {
            (Some(a), Some(b)) => {
                if a.starts_with(b.as_str()) {
                    Some(a.clone())
                } else if b.starts_with(a.as_str()) {
                    Some(b.clone())
                } else {
                    return None;
                }
            }
            (Some(p), None) | (None, Some(p)) => Some(p.clone()),
            (None, None) => None,
        };
        let conforms = self.conforms.union(&other.conforms).cloned().collect();
        let interval = match (&self.interval, &other.interval) {
            (Some(a), Some(b)) => Some(Box::new(a.meet(b))),
            (Some(interval), None) | (None, Some(interval)) => Some(interval.clone()),
            (None, None) => None,
        };
        let name_shape = match (self.name_shape, other.name_shape) {
            (Some(a), Some(b)) if a != b => return None,
            (a, b) => a.or(b),
        };
        let views = Self::narrowest(self.views.iter().chain(other.views.iter()));
        let among = match (&self.among, &other.among) {
            (Some(a), Some(b)) => Some(Arc::new(a.meet(b)?)),
            (a, b) => a.as_ref().or(b.as_ref()).cloned(),
        };
        Some(Refinement {
            prefix,
            conforms,
            interval,
            name_shape,
            views,
            among,
        })
    }

    /// Join: the weakest constraint both sides imply — the longest
    /// common prefix (a side without one implies none), the
    /// intersection of the conformance sets, the union of the listings
    /// where both sides have one, and the name shape only when both sides
    /// pin the same one. `None` when nothing remains
    /// (the join carries no refinement).
    fn join(&self, other: &Refinement) -> Option<Refinement> {
        let prefix = match (&self.prefix, &other.prefix) {
            (Some(a), Some(b)) => {
                let common: String = a
                    .chars()
                    .zip(b.chars())
                    .take_while(|(x, y)| x == y)
                    .map(|(x, _)| x)
                    .collect();
                if common.is_empty() {
                    None
                } else {
                    Some(common)
                }
            }
            _ => None,
        };
        let conforms = self
            .conforms
            .intersection(&other.conforms)
            .cloned()
            .collect();
        let interval = match (&self.interval, &other.interval) {
            (Some(a), Some(b)) => a.join(b).map(Box::new),
            _ => None,
        };
        let name_shape = self
            .name_shape
            .filter(|shape| other.name_shape == Some(*shape));
        // The join reads what either side reads: each view of one side
        // the other side's views all nest in, or the wider of a pair.
        let views = Self::narrowest(self.views.iter().flat_map(|mine| {
            other.views.iter().filter_map(move |theirs| {
                if mine.nests_in(theirs) {
                    Some(theirs)
                } else if theirs.nests_in(mine) {
                    Some(mine)
                } else {
                    None
                }
            })
        }));
        let among = match (&self.among, &other.among) {
            (Some(a), Some(b)) => a.join(b).map(Arc::new),
            _ => None,
        };
        let joined = Refinement {
            prefix,
            conforms,
            interval,
            name_shape,
            views,
            among,
        };
        if joined.is_empty() {
            None
        } else {
            Some(joined)
        }
    }

    /// True when `other` is at least as constrained as `self` —
    /// every value satisfying `other` satisfies `self`. The
    /// inclusion check behind [`Type::includes`].
    fn implied_by(&self, other: &Refinement) -> bool {
        let prefix_implied = match (&self.prefix, &other.prefix) {
            (Some(a), Some(b)) => b.starts_with(a.as_str()),
            (Some(_), None) => false,
            (None, _) => true,
        };
        let interval_implied = match (&self.interval, &other.interval) {
            (Some(a), Some(b)) => a.implied_by(b),
            (Some(_), None) => false,
            (None, _) => true,
        };
        let shape_implied = match (self.name_shape, other.name_shape) {
            (Some(a), Some(b)) => a == b,
            (Some(_), None) => false,
            (None, _) => true,
        };
        let views_implied = self
            .views
            .iter()
            .all(|mine| other.views.iter().any(|theirs| theirs.nests_in(mine)));
        let among_implied = match (&self.among, &other.among) {
            (Some(a), Some(b)) => a.holds(b),
            (Some(_), None) => false,
            (None, _) => true,
        };
        prefix_implied
            && among_implied
            && interval_implied
            && shape_implied
            && views_implied
            && self.conforms.is_subset(&other.conforms)
    }

    /// True when the value satisfies the row-locally checkable
    /// halves of the refinement: the lexical prefix, the listing and the
    /// name shape. A value that is no entity is in no listing. Values without a lexical form satisfy no prefix; only
    /// an attribute value has a name half, and one whose halves do
    /// not parse under the strict domain/name vocabulary (a legacy
    /// shape like `person/display_name`) satisfies no shape rather
    /// than misclassify. Conformance is deliberately not checked
    /// here — see the field doc; its enforcement is the desugared
    /// premises' job.
    pub fn admits(&self, value: &Value) -> bool {
        if let Some(prefix) = &self.prefix
            && !lexical_form(value).is_some_and(|form| form.starts_with(prefix.as_str()))
        {
            return false;
        }
        if let Some(shape) = self.name_shape {
            let Value::Symbol(attribute) = value else {
                return false;
            };
            let shaped = attribute.split().is_ok_and(|(_, name)| match shape {
                NameShape::Symbol => name.symbol().is_some(),
                NameShape::Position => name.position().is_some(),
            });
            if !shaped {
                return false;
            }
        }
        if let Some(among) = &self.among
            && !among.admits(value)
        {
            return false;
        }
        self.views.iter().all(|view| view.holds(value))
    }
}

impl Display for Refinement {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        let mut separate = false;
        if let Some(prefix) = &self.prefix {
            write!(f, "starts-with {prefix:?}")?;
            separate = true;
        }
        if let Some(shape) = self.name_shape {
            if separate {
                write!(f, " & ")?;
            }
            let shape = match shape {
                NameShape::Symbol => "symbol",
                NameShape::Position => "position",
            };
            write!(f, "named-by {shape}")?;
            separate = true;
        }
        match self.among.as_deref() {
            Some(Among::Entities(listed)) => {
                if separate {
                    write!(f, " & ")?;
                }
                write!(f, "among")?;
                for entity in listed {
                    write!(f, " {entity}")?;
                }
                separate = true;
            }
            Some(Among::Shapes(shapes)) => {
                for shape in shapes {
                    if separate {
                        write!(f, " & ")?;
                    }
                    write!(f, "shaped {shape}")?;
                    separate = true;
                }
            }
            None => {}
        }
        for concept in self.conforms.iter() {
            if separate {
                write!(f, " & ")?;
            }
            write!(f, "conforms-to {concept}")?;
            separate = true;
        }
        for view in self.views.iter() {
            if separate {
                write!(f, " & ")?;
            }
            write!(f, "viewed-as {}", view.uri())?;
            separate = true;
        }
        if let Some(interval) = &self.interval {
            let mut side = |bound: &Option<IntervalBound>,
                            strict: &str,
                            inclusive: &str,
                            separate: &mut bool|
             -> FmtResult {
                if let Some(bound) = bound {
                    if *separate {
                        write!(f, " & ")?;
                    }
                    let relation = if bound.inclusive { inclusive } else { strict };
                    match bound.value() {
                        Some(value) => write!(f, "{relation} {value:?}")?,
                        _ => write!(f, "{relation} <{} bytes>", bound.encoded.len())?,
                    }
                    *separate = true;
                }
                Ok(())
            };
            side(&interval.lower, ">", ">=", &mut separate)?;
            side(&interval.upper, "<", "<=", &mut separate)?;
        }
        Ok(())
    }
}

/// Whether a read declaring the type `read` over a relation reads what a
/// rule head declaring `concluded` over it derives: a rule is found by
/// the relation's identifier and type. A read declaring no type reads
/// every type, as it reads stored facts of every type, and a head
/// declaring none concludes what any read may take, its values read
/// through the read's type one by one. Two types read each other where
/// their value shapes meet (`composite:` and `map:`), and every number
/// type reads every other, as a number read sees each number through
/// its own type: numbers are one band.
pub fn reads_concluded(read: Option<ValueType>, concluded: Option<ValueType>) -> bool {
    match (read, concluded) {
        (Some(read), Some(concluded)) => {
            read == concluded
                || (read.is_number() && concluded.is_number())
                || Primitive::singleton(read)
                    .intersect(Primitive::singleton(concluded))
                    .is_some()
        }
        _ => true,
    }
}

/// The lexical form of a value, if its kind has one: the string
/// content, the symbol's `namespace/predicate` name, or the
/// entity's URI. This is the form prefix refinements and the
/// `starts-with` predicate compare against.
pub fn lexical_form(value: &Value) -> Option<String> {
    match value {
        Value::String(content) => Some(content.clone()),
        Value::Symbol(symbol) => Some(String::from(symbol)),
        Value::Entity(entity) => Some(entity.as_str().to_string()),
        _ => None,
    }
}

impl Type {
    /// The type whose only inhabitant is the `Nothing` atom: the
    /// "absent" row-layer value.
    pub fn nothing() -> Type {
        Type::Primitive(Primitive::NOTHING)
    }

    /// Widen this type to also admit the `Nothing` atom, marking an
    /// admissible absent value. Idempotent.
    pub fn optional(self) -> Type {
        match self {
            Type::Primitive(p) => Type::Primitive(p.union(Primitive::NOTHING)),
            Type::Refined(p, r) => Type::Refined(p.union(Primitive::NOTHING), r),
        }
    }

    /// The shapes whose values this type reads as they are: those it lists,
    /// unless it reads through a sized number type.
    pub(crate) fn read_as_is(&self) -> Primitive {
        let viewed = self
            .refinement()
            .is_some_and(|refinement| !refinement.views.is_empty());
        match viewed {
            true => Primitive::EMPTY,
            false => self.primitive_part(),
        }
    }

    /// `value` as this type reads it, or `None` when the type does not
    /// admit it. A number of a type this one does not list is read through
    /// the number type it does list, as [`Value::viewed_as`] reads it: a
    /// natural field sees an integer `5` as the natural `5`, and does not
    /// see `-3`. Every other value is admitted as it is or not at all.
    pub fn view(&self, value: Value) -> Option<Value> {
        if self.omits_past_place_limit(&value) {
            return None;
        }
        let mut value = value;
        if let Type::Refined(_, refinement) = self {
            for view in refinement.views.iter() {
                value = value.viewed_as(view)?;
            }
        }
        let primitive = self.primitive_part();
        let shape = value.data_type();
        if !primitive.contains(shape) {
            if !shape.is_number() {
                return None;
            }
            value = [
                ValueType::SignedInt,
                ValueType::UnsignedInt,
                ValueType::Float,
                ValueType::Decimal,
            ]
            .into_iter()
            .filter(|number| primitive.contains(*number))
            .find_map(|number| {
                value
                    .clone()
                    .viewed_as(number)
                    .filter(|viewed| viewed.data_type() == number)
            })?;
        }
        match self {
            Type::Primitive(_) => Some(value),
            Type::Refined(_, r) => r.admits(&value).then_some(value),
        }
    }

    /// Whether `value` is a decimal past the place limit and this type reads
    /// numbers only as decimals or integers, which omit it on every peer.
    /// No commit writes one, so it is a peer's; a type that also reads
    /// floats sees it. TODO(#1159): report it as set aside, not only omit it.
    #[inline]
    pub(crate) fn omits_past_place_limit(&self, value: &Value) -> bool {
        match value {
            Value::Decimal(decimal) => self.omits_decimal(decimal),
            _ => false,
        }
    }

    // Out of line and cold: a decimal is rare on a read, and keeping the
    // check out of `view` and `admits` keeps them small enough to inline.
    #[cold]
    #[inline(never)]
    fn omits_decimal(&self, decimal: &dialog_number::Number) -> bool {
        decimal.exceeds_decimal_places() && !self.primitive_part().contains(ValueType::Float)
    }

    /// Whether a variable of this type reads `value` at all: as it is,
    /// or through a number view. What [`Match::bind`] accepts for the
    /// variable, without binding it.
    ///
    /// [`Match::bind`]: crate::Match::bind
    pub fn reads(&self, value: &Value) -> bool {
        (matches!(self, Type::Primitive(_)) && self.admits(value))
            || self.view(value.clone()).is_some()
    }

    /// The sized number type this type reads its numbers through, a sized
    /// natural or integer, `natural:8` or `integer:16`, if it reads them through
    /// one: a number it reads is that type's value of it, a number past
    /// a sized integer's range none. An unrefined type reads through
    /// none.
    pub(crate) fn sized_view(&self) -> Option<ValueType> {
        match self {
            Type::Primitive(_) => None,
            // A sized number type only: `decimal:N` is checked by the
            // decimal precision rules, which require explicit rounding.
            Type::Refined(_, refinement) => refinement
                .views
                .iter()
                .find(|view| view.is_view() && !matches!(view, ValueType::DecimalPlaces(_))),
        }
    }

    /// The type of what is stored that this one reads: the types of value and
    /// the number types it reads them through. Whatever else it asks of a
    /// value is left out, and so is absence.
    pub(crate) fn stored(&self) -> Self {
        match self.clone().required() {
            Type::Refined(primitive, refinement) if !refinement.views.is_empty() => {
                let views = refinement.views;
                Type::Refined(
                    primitive,
                    Refinement {
                        views,
                        ..Refinement::default()
                    },
                )
            }
            Type::Refined(primitive, _) | Type::Primitive(primitive) => Type::Primitive(primitive),
        }
    }

    /// This type without any comparison interval: range pushdown for an
    /// interval is decided separately by `ConceptQuery::bounds` (which
    /// checks `pushes_interval`), whereas every other part of the type
    /// (primitive membership, sized views, prefix, name shape, conformance)
    /// can narrow an inner concept scan directly.
    pub(crate) fn without_interval(&self) -> Self {
        match self {
            Type::Primitive(primitive) => Type::Primitive(*primitive),
            Type::Refined(primitive, refinement) if refinement.interval.is_some() => {
                let mut stripped = refinement.clone();
                stripped.interval = None;
                if stripped.is_empty() {
                    Type::Primitive(*primitive)
                } else {
                    Type::Refined(*primitive, stripped)
                }
            }
            other => other.clone(),
        }
    }

    /// This type with the bounds `other` states, and no other of its
    /// refinements.
    pub(crate) fn bounded_as(self, other: &Type) -> Self {
        let Some(interval) = other
            .refinement()
            .and_then(|refinement| refinement.interval.clone())
        else {
            return self;
        };
        let (primitive, mut refinement) = match self {
            Type::Primitive(primitive) => (primitive, Refinement::default()),
            Type::Refined(primitive, refinement) => (primitive, refinement),
        };
        refinement.interval = Some(interval);
        Type::Refined(primitive, refinement)
    }

    /// Whether this type reads every number as a float, the natural
    /// 2^53 + 1 as 2^53. A number written out is compared with what such a
    /// type reads as the value the type would read of it. The literal
    /// adapts as written to every other type.
    pub(crate) fn reads_floats(&self) -> bool {
        self.primitive_part().required() == Primitive::from(ValueType::Float)
    }

    /// True when the given runtime value inhabits this type: the
    /// value's data type is a member of the primitive part, and the
    /// refinement (if any) admits the value itself.
    // Asked of every row a read finds: a call here is one more for each.
    #[inline]
    pub fn admits(&self, value: &Value) -> bool {
        if !self.primitive_part().contains(value.data_type()) || self.omits_past_place_limit(value)
        {
            return false;
        }
        match self {
            Type::Refined(_, r) => r.admits(value),
            Type::Primitive(_) => true,
        }
    }

    /// The inverse of [`optional`]: strip the `Nothing` atom if
    /// present, yielding the type that requires a present value.
    /// Idempotent.
    pub fn required(self) -> Type {
        match self {
            Type::Primitive(p) => Type::Primitive(p.required()),
            Type::Refined(p, r) => Type::Refined(p.required(), r),
        }
    }

    /// Refine this type with a lexical prefix constraint.
    ///
    /// The membership is narrowed to the TEXTUAL kinds (the kinds
    /// with a lexical form; the `Nothing` bit, if present, rides
    /// along untouched — refinements constrain present values).
    /// Returns `None` when no member could carry a lexical form —
    /// an empty meet. An empty prefix is no constraint and returns
    /// the type unchanged; an existing prefix refinement is met
    /// against the new one.
    pub fn with_prefix(self, prefix: impl Into<String>) -> Option<Type> {
        let prefix = prefix.into();
        if prefix.is_empty() {
            return Some(self);
        }
        let membership = self
            .primitive_part()
            .intersect(Primitive::TEXTUAL.union(Primitive::NOTHING))?;
        if membership.required().is_empty() {
            return None;
        }
        let refinement = match &self {
            Type::Refined(_, existing) => existing.meet(&Refinement::prefix(prefix))?,
            _ => Refinement::prefix(prefix),
        };
        Some(Type::Refined(membership, refinement))
    }

    /// Refine this type with one side of an interval, as a
    /// comparison predicate proves it: `lower` selects which side,
    /// `inclusive` whether the bound itself is admitted.
    ///
    /// The membership narrows to the COMPARABLE kinds (plus a riding
    /// `Nothing` bit); the interval records the LITERAL's own type,
    /// because a NUMERIC comparison adapts its literal to each row's
    /// type — an interval typed `UnsignedInt` still admits floats.
    /// (Non-numeric literals never adapt.) A read is not filtered by it: see
    /// the field doc for what checks it. Returns `None` when
    /// no member could be comparable — an empty meet. A
    /// non-comparable bound value is no constraint and returns the
    /// type unchanged (the comparison itself will filter every row).
    ///
    /// An infinity at the end of its side (`inf` above, `-inf` below)
    /// bounds nothing: the membership narrows as for any number, and no
    /// interval is added, so `int <= inf` is `int`. An infinity at the
    /// other end (`int >= inf`) is a bound like any other.
    pub fn with_interval(self, bound: &Value, inclusive: bool, lower: bool) -> Option<Type> {
        let value_type = bound.data_type();
        if !Primitive::COMPARABLE.contains(value_type) {
            return Some(self);
        }
        if unbounding(bound, lower) {
            let membership = self
                .primitive_part()
                .intersect(Primitive::NUMBERS.union(Primitive::NOTHING))?;
            if membership.required().is_empty() {
                return None;
            }
            return Some(match self {
                Type::Refined(_, refinement) => Type::Refined(membership, refinement),
                Type::Primitive(_) => Type::Primitive(membership),
            });
        }
        // A numeric literal adapts to each row's numeric type, so any
        // numeric member may still match; a non-numeric literal never
        // adapts, so only rows of the literal's own type can order
        // against it and the membership narrows to exactly that type.
        let admissible = if Primitive::NUMBERS.contains(value_type) {
            Primitive::NUMBERS
        } else {
            Primitive::singleton(value_type)
        };
        let membership = self
            .primitive_part()
            .intersect(admissible.union(Primitive::NOTHING))?;
        if membership.required().is_empty() {
            return None;
        }
        let bound = IntervalBound {
            value_type,
            encoded: encode_value_owned(bound),
            inclusive,
        };
        let interval = Interval::bound(bound, lower);
        let refinement = match &self {
            Type::Refined(_, existing) => existing.meet(&Refinement::interval(interval))?,
            _ => Refinement::interval(interval),
        };
        Some(Type::Refined(membership, refinement))
    }

    /// Constrain this type's values to entities conforming to the
    /// given concept — the lattice form of a concept-typed field.
    ///
    /// The membership narrows to Entity (the `Nothing` bit, if
    /// present, rides along — an optional concept-typed field is
    /// still optional). Returns `None` when no entity could inhabit
    /// the type — an empty meet, the ordinary
    /// known-types-misalign conflict. Conformance accumulates: an
    /// existing refinement gains the concept.
    pub fn with_conformance(self, concept: ConceptRef) -> Option<Type> {
        let membership = self
            .primitive_part()
            .intersect(Primitive::from(ValueType::Entity).union(Primitive::NOTHING))?;
        if membership.required().is_empty() {
            return None;
        }
        let mut refinement = match self {
            Type::Refined(_, r) => r,
            Type::Primitive(_) => Refinement::default(),
        };
        refinement.conforms.insert(concept);
        Some(Type::Refined(membership, refinement))
    }

    /// Whether this type lists the entities its values are among
    /// ([`Refinement::among`]).
    pub(crate) fn lists(&self) -> bool {
        self.refinement()
            .is_some_and(|refined| matches!(refined.among.as_deref(), Some(Among::Entities(_))))
    }

    /// Constrain this type's values to the entities of `listed`.
    ///
    /// The membership narrows to Entity (the `Nothing` bit, if present,
    /// rides along). `None` when nothing is left: `listed` is empty, the
    /// membership excludes Entity, or an existing listing shares no
    /// entity with this one.
    pub fn with_among(self, listed: impl IntoIterator<Item = Entity>) -> Option<Type> {
        let listed: BTreeSet<Entity> = listed.into_iter().collect();
        let membership = self
            .primitive_part()
            .intersect(Primitive::from(ValueType::Entity).union(Primitive::NOTHING))?;
        if listed.is_empty() || membership.required().is_empty() {
            return None;
        }
        let refinement = match &self {
            Type::Refined(_, existing) => existing.meet(&Refinement::among(listed))?,
            Type::Primitive(_) => Refinement::among(listed),
        };
        Some(Type::Refined(membership, refinement))
    }

    /// Constrain this type's values to those of `shape`. `None` where this
    /// type holds no value of its kind.
    pub(crate) fn with_shape(self, shape: Arc<ValueShape>) -> Option<Type> {
        self.with_shapes(&Arc::new(Among::Shapes(BTreeSet::from([shape]))))
    }

    /// Constrain this type's values to those of every shape of `among`,
    /// which is shared by each type it is given to.
    pub(crate) fn with_shapes(self, among: &Arc<Among>) -> Option<Type> {
        let Among::Shapes(shapes) = among.as_ref() else {
            return None;
        };
        let membership = shapes
            .iter()
            .try_fold(self.primitive_part(), |membership, shape| {
                membership.intersect(shape.membership().union(Primitive::NOTHING))
            })?;
        if membership.required().is_empty() {
            return None;
        }
        let shaped = Refinement {
            among: Some(among.clone()),
            ..Refinement::default()
        };
        let refinement = match &self {
            Type::Refined(_, existing) => existing.meet(&shaped)?,
            Type::Primitive(_) => shaped,
        };
        Some(Type::Refined(membership, refinement))
    }

    /// How many leaves the shapes of this type look at, at most, to tell
    /// whether a value is of them.
    pub(crate) fn shape_checks(&self) -> usize {
        match self.refinement().and_then(|held| held.among.as_deref()) {
            Some(Among::Shapes(shapes)) => shapes
                .iter()
                .fold(0, |checks, shape| checks.saturating_add(shape.checks())),
            _ => 0,
        }
    }

    /// This type of values of any shape.
    pub(crate) fn without_shapes(&self) -> Self {
        match self {
            Type::Refined(primitive, refinement) if self.has_shape() => {
                let mut open = refinement.clone();
                open.among = None;
                match open.is_empty() {
                    true => Type::Primitive(*primitive),
                    false => Type::Refined(*primitive, open),
                }
            }
            other => other.clone(),
        }
    }

    /// Whether this type is of the values of a shape ([`ValueShape`]).
    pub(crate) fn has_shape(&self) -> bool {
        self.refinement()
            .is_some_and(|held| matches!(held.among.as_deref(), Some(Among::Shapes(_))))
    }

    /// The type of the values of the shape of `pattern`, a map, a tuple or a
    /// list.
    pub(crate) fn shaped(pattern: &Pattern) -> Option<Type> {
        Type::from(Primitive::ALL).with_shape(Arc::new(ValueShape::of(pattern)))
    }

    /// The type of the values that are elected among where `value` is asked
    /// for: every number for a number, whatever type holds it (#1145), those
    /// of its shape for a map, a tuple or a list, and else those of its own
    /// type.
    pub(crate) fn of_equal(value: &Value) -> Type {
        let own = value.data_type();
        if own.is_number() {
            return Type::Primitive(Primitive::NUMBERS);
        }
        let held = Type::from(own);
        match value {
            Value::Composite(composite) => Pattern::holding(composite)
                .and_then(|pattern| held.clone().with_shape(Arc::new(ValueShape::of(&pattern))))
                .unwrap_or(held),
            _ => held,
        }
    }

    /// Constrain this type's values to attributes whose name half
    /// has the given shape — symbols for a dictionary's entries,
    /// positions for an ordered relation's members.
    ///
    /// The membership narrows to Symbol, the only kind with a name
    /// half (the `Nothing` bit, if present, rides along — an
    /// optional field stays optional). Returns `None` when no
    /// attribute could inhabit the type — an empty meet, either
    /// because the membership excludes Symbol or because an
    /// existing refinement already pins the other shape.
    pub fn with_name_shape(self, shape: NameShape) -> Option<Type> {
        let membership = self
            .primitive_part()
            .intersect(Primitive::from(ValueType::Symbol).union(Primitive::NOTHING))?;
        if membership.required().is_empty() {
            return None;
        }
        let refinement = match &self {
            Type::Refined(_, existing) => existing.meet(&Refinement::name_shape(shape))?,
            Type::Primitive(_) => Refinement::name_shape(shape),
        };
        Some(Type::Refined(membership, refinement))
    }

    /// This type without a bound at the infinity that ends its side
    /// (`<= inf`, `< inf`, `>= -inf`, `> -inf`), which bounds nothing (see
    /// [`Type::with_interval`]): a type a release before this one stored
    /// so is read as the type without that bound. Unrefined when nothing
    /// else refines it.
    pub(crate) fn without_unbounding(self) -> Type {
        match self {
            Type::Refined(primitive, mut refinement) => {
                refinement.interval = refinement
                    .interval
                    .and_then(|interval| interval.without_unbounding())
                    .map(Box::new);
                if refinement.is_empty() {
                    Type::Primitive(primitive)
                } else {
                    Type::Refined(primitive, refinement)
                }
            }
            unrefined => unrefined,
        }
    }

    /// The refinement layered onto this type, if any.
    pub fn refinement(&self) -> Option<&Refinement> {
        match self {
            Type::Refined(_, r) => Some(r),
            Type::Primitive(_) => None,
        }
    }

    /// Whether this type's interval proves every number it admits is
    /// not negative: a lower bound of `>= b` with `b > -1`, or `> b`
    /// with `b >= -1`. Integers above such a bound are naturals.
    pub fn proves_non_negative(&self) -> bool {
        let Some(interval) = self.refinement().and_then(|r| r.interval.as_deref()) else {
            return false;
        };
        let Some(lower) = &interval.lower else {
            return false;
        };
        let Some(bound) = lower.value() else {
            return false;
        };
        match bound {
            Value::UnsignedInt(_) => true,
            Value::SignedInt(bound) => {
                if lower.inclusive {
                    bound > -1
                } else {
                    bound >= -1
                }
            }
            Value::Float(bound) => {
                if lower.inclusive {
                    bound > -1.0
                } else {
                    bound >= -1.0
                }
            }
            _ => false,
        }
    }

    /// This type as the number band reads it: an integer the type's
    /// interval proves non-negative (`?n >= 0`) is a natural, since
    /// every non-negative number reads as one. A float stays a float,
    /// a type without such a bound is returned as it is.
    ///
    /// So is one that holds more than numbers. A read elects among the
    /// values its type holds, and the bound says which of those are kept:
    /// without its integers `{int, text} >= 5` passes over a newest `-5` for
    /// the text before it, which no bound on numbers holds back.
    pub fn normalized(self) -> Type {
        let membership = self.primitive_part();
        let numbers = membership.required().without(Primitive::NUMBERS).is_empty();
        if !numbers || !membership.contains(ValueType::SignedInt) || !self.proves_non_negative() {
            return self;
        }
        let narrowed = membership
            .without(Primitive::singleton(ValueType::SignedInt))
            .union(Primitive::singleton(ValueType::UnsignedInt));
        self.with_primitive_part(narrowed)
    }

    /// Rebuild this type around a replacement primitive part,
    /// preserving its refinement structure. The unifier uses this
    /// so a resolution that narrows membership does not silently
    /// shed the rest of the type.
    pub(crate) fn with_primitive_part(&self, p: Primitive) -> Type {
        match self {
            Type::Primitive(_) => Type::Primitive(p),
            Type::Refined(_, r) => Type::Refined(p, r.clone()),
        }
    }

    /// `written`, a number written out, as a value of this type, where the
    /// type holds it: a float the float nearest it, and every other type that
    /// number alone, so a natural holds no `1.5` and a `natural:8` no `300`.
    /// A type of several number types holds what one of them does. A stored
    /// `1.5` is another thing: a natural reads it, as `1`.
    pub(crate) fn holds_written(&self, written: &Value) -> Option<Value> {
        let read = self.view(written.clone())?;
        if read.same_number(written) {
            return Some(read);
        }
        // Read through the first number type it lists, the number is another.
        // A float is last, which holds the one nearest the number.
        [
            ValueType::SignedInt,
            ValueType::UnsignedInt,
            ValueType::Decimal,
            ValueType::Float,
        ]
        .into_iter()
        .filter(|number| self.primitive_part().contains(*number))
        .find_map(|number| {
            let held = written.clone().viewed_as(number)?;
            let held = (held.data_type() == number).then_some(held)?;
            let nearest = number == ValueType::Float || held.same_number(written);
            (nearest && self.view(held.clone())? == held).then_some(held)
        })
    }

    /// What this type reads a number as and nothing else of it: its number
    /// types and the sized ones it reads through. `None` where it holds none.
    pub(crate) fn number_reading(&self) -> Option<Type> {
        let numbers = self.primitive_part().intersect(Primitive::NUMBERS)?;
        let views = self.refinement().map(|refinement| &refinement.views);
        Some(match views.filter(|views| !views.is_empty()) {
            // A sized type reads a number the same whichever number types it
            // is met with.
            Some(views) => Type::Refined(
                Primitive::NUMBERS,
                Refinement {
                    views: *views,
                    ..Refinement::default()
                },
            ),
            None => Type::Primitive(numbers),
        })
    }

    /// This type with every number, each read as it is stored: its other
    /// members and refinements stay, and what it reads a number through goes.
    pub(crate) fn reading_every_number(&self) -> Type {
        let primitive = self.primitive_part().union(Primitive::NUMBERS);
        match self.refinement() {
            Some(refinement) => {
                let refinement = Refinement {
                    views: Views::default(),
                    ..refinement.clone()
                };
                match refinement.is_empty() {
                    true => Type::Primitive(primitive),
                    false => Type::Refined(primitive, refinement),
                }
            }
            None => Type::Primitive(primitive),
        }
    }

    /// This type within the range of the stored numbers that `sized`, a sized
    /// whole number type, reads. A fraction reads as the whole number below
    /// it, so the range is from the least number of the type up to the one
    /// past its greatest: `natural:8` reads `255.9` and not `-0.5`, which
    /// reads as `-1`. A type of another kind has no range, and adds none.
    pub(crate) fn within_range_of(self, sized: &Type) -> Type {
        let (least, past) = match sized.sized_view() {
            Some(ValueType::U8) => (Value::UnsignedInt(0), Some(Value::UnsignedInt(1 << 8))),
            Some(ValueType::U16) => (Value::UnsignedInt(0), Some(Value::UnsignedInt(1 << 16))),
            Some(ValueType::U32) => (Value::UnsignedInt(0), Some(Value::UnsignedInt(1 << 32))),
            Some(ValueType::U64) => (Value::UnsignedInt(0), Some(Value::UnsignedInt(1 << 64))),
            Some(ValueType::U128) => (Value::UnsignedInt(0), None),
            Some(ValueType::I8) => (Value::SignedInt(-(1 << 7)), Some(Value::SignedInt(1 << 7))),
            Some(ValueType::I16) => (
                Value::SignedInt(-(1 << 15)),
                Some(Value::SignedInt(1 << 15)),
            ),
            Some(ValueType::I32) => (
                Value::SignedInt(-(1 << 31)),
                Some(Value::SignedInt(1 << 31)),
            ),
            Some(ValueType::I64) => (
                Value::SignedInt(-(1 << 63)),
                Some(Value::SignedInt(1 << 63)),
            ),
            _ => return self,
        };
        let within = self.clone().with_interval(&least, true, true);
        let within = match past {
            Some(past) => within.and_then(|kind| kind.with_interval(&past, false, false)),
            None => within,
        };
        within.unwrap_or(self)
    }

    /// Set intersection: the meet of both memberships and both
    /// refinements. Returns `None` when the result is empty: no
    /// admissible shapes survive.
    ///
    /// Refinements are constraints: the meet carries the
    /// conjunction. Two refined sides must have jointly
    /// satisfiable refinements.
    pub fn intersect(&self, other: &Type) -> Option<Type> {
        self.meet_with(other, Primitive::intersect)
    }

    /// [`Self::intersect`] with memberships met as sets of values
    /// ([`Primitive::meet_values`]): a natural read and an integer read
    /// of one value meet as a natural.
    pub fn meet_values(&self, other: &Type) -> Option<Type> {
        self.meet_with(other, Primitive::meet_values)
    }

    fn meet_with(
        &self,
        other: &Type,
        meet: fn(Primitive, Primitive) -> Option<Primitive>,
    ) -> Option<Type> {
        let p = meet(self.primitive_part(), other.primitive_part())?;
        let refinement = match (self.refinement(), other.refinement()) {
            (Some(a), Some(b)) => Some(a.meet(b)?),
            (Some(r), None) | (None, Some(r)) => Some(r.clone()),
            (None, None) => None,
        };
        Some(match refinement {
            // Uphold the never-empty refinement invariant.
            Some(refinement) if !refinement.is_empty() => Type::Refined(p, refinement),
            _ => Type::Primitive(p),
        })
    }

    /// Set union of both memberships.
    ///
    /// Refinements weaken at a join: two refined sides keep their
    /// weakest common implication (the longest common prefix), a
    /// refined side joined with an unrefined one sheds the
    /// refinement entirely — the union must admit everything either
    /// side admits.
    pub fn union(&self, other: &Type) -> Type {
        let p = self.primitive_part().union(other.primitive_part());
        if let (Some(a), Some(b)) = (self.refinement(), other.refinement())
            && let Some(joined) = a.join(b)
        {
            return Type::Refined(p, joined);
        }
        Type::Primitive(p)
    }

    /// Subtype check. Returns `true` iff every shape `other`
    /// admits is also admitted by `self`.
    pub fn includes(&self, other: &Type) -> bool {
        if !self.primitive_part().includes(other.primitive_part()) {
            return false;
        }
        // A refined type admits fewer values than its membership: it
        // includes `other` only if `other` is at least as
        // constrained (other's constraints imply ours). An unrefined
        // type over-approximates any refinement of its membership.
        match (self.refinement(), other.refinement()) {
            (Some(a), Some(b)) => a.implied_by(b),
            (Some(_), None) => false,
            (None, _) => true,
        }
    }

    /// Returns `true` iff this type admits the `Nothing` atom.
    pub fn is_optional(&self) -> bool {
        self.primitive_part().contains_nothing()
    }

    /// The primitive part of this type, regardless of variant.
    pub fn primitive_part(&self) -> Primitive {
        match self {
            Type::Primitive(p) => *p,
            Type::Refined(p, _) => *p,
        }
    }

    /// Legacy storage-codec view: if this type reduces to exactly
    /// one [`ValueType`] (no `Nothing`), return it. A refinement
    /// does not change the storage type, so a refined singleton
    /// still reports its member.
    pub fn as_value_type(&self) -> Option<ValueType> {
        match self {
            Type::Primitive(p) => p.as_singleton(),
            Type::Refined(p, _) => p.as_singleton(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dialog_corpus::SizedFloat;
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};

    fn p(vt: ValueType) -> Type {
        Type::from(vt)
    }
    fn o(vt: ValueType) -> Type {
        Type::from(vt).optional()
    }

    /// A set of views walks exactly the sized number types, in type
    /// order, and yields each it holds: its list is every type that is a
    /// view and no other.
    #[dialog_common::test]
    fn it_walks_every_sized_number_type_and_no_other() {
        let sized: Vec<ValueType> = ValueType::ALL
            .into_iter()
            .filter(|kind| kind.is_view())
            .collect();
        assert_eq!(Views::SIZED.to_vec(), sized);
        let all = Views::from_iter(sized.iter().copied());
        assert_eq!(all.iter().collect::<Vec<_>>(), sized);
        let some = Views::from_iter([ValueType::U16, ValueType::I8]);
        assert_eq!(
            some.iter().collect::<Vec<_>>(),
            [ValueType::U16, ValueType::I8]
        );
    }

    /// The band reads an integer a lower bound proves non-negative as
    /// a natural: `>= 0`, `> -1` and `>= -0.5` prove it, `>= -1`,
    /// `> -2` and an upper bound do not. A float keeps its type under
    /// every bound, and a natural is one already.
    #[dialog_common::test]
    fn it_reads_a_non_negative_integer_as_a_natural() {
        let integer = Type::from(ValueType::SignedInt);
        let natural = Type::from(ValueType::UnsignedInt);
        let proving: [(Value, bool); 4] = [
            (Value::UnsignedInt(0), true),
            (Value::SignedInt(0), true),
            (Value::SignedInt(-1), false),
            (Value::Float(-0.5), true),
        ];
        for (bound, inclusive) in proving {
            let bounded = integer
                .clone()
                .with_interval(&bound, inclusive, true)
                .expect("an integer admits an interval");
            assert!(
                bounded.proves_non_negative(),
                "{bounded} proves non-negative"
            );
            let narrowed = bounded.clone().normalized();
            assert_eq!(
                narrowed.primitive_part(),
                natural.primitive_part(),
                "{bounded} reads as a natural"
            );
            assert_eq!(
                narrowed.refinement(),
                bounded.refinement(),
                "the bound is kept"
            );
        }
        let leaving: [(Value, bool, bool); 3] = [
            (Value::SignedInt(-1), true, true),
            (Value::SignedInt(-2), false, true),
            (Value::SignedInt(10), true, false),
        ];
        for (bound, inclusive, lower) in leaving {
            let bounded = integer
                .clone()
                .with_interval(&bound, inclusive, lower)
                .expect("an integer admits an interval");
            assert!(
                !bounded.proves_non_negative(),
                "{bounded} admits a negative"
            );
            assert_eq!(
                bounded.clone().normalized(),
                bounded,
                "{bounded} stays an integer"
            );
        }
        let float = Type::from(ValueType::Float)
            .with_interval(&Value::UnsignedInt(0), true, true)
            .expect("a float admits an interval");
        assert_eq!(float.clone().normalized(), float, "a float stays a float");
        let mut mixed = float.with_primitive_part(
            Primitive::from(ValueType::SignedInt).union(Primitive::from(ValueType::String)),
        );
        for _ in 0..2 {
            assert_eq!(
                mixed.clone().normalized(),
                mixed,
                "{mixed} reads a negative"
            );
            mixed = mixed.optional();
        }
        let open = Type::from(Primitive::NUMERIC)
            .with_interval(&Value::UnsignedInt(0), true, true)
            .expect("a number admits an interval");
        assert_eq!(
            open.normalized().primitive_part(),
            Primitive::singleton(ValueType::UnsignedInt)
                .union(Primitive::singleton(ValueType::Float)),
            "an open number above zero is a natural or a float"
        );
    }

    /// Interval refinements meet by intersection and join by convex hull
    /// within one literal type; the membership narrows to NUMERIC and a
    /// non-numeric member set is an empty meet.
    #[dialog_common::test]
    fn it_meets_and_joins_intervals() {
        let base = Type::from(Primitive::NUMERIC);
        let ge2 = base
            .clone()
            .with_interval(&Value::UnsignedInt(2), true, true)
            .expect("numeric admits an interval");
        let ge5 = base
            .clone()
            .with_interval(&Value::UnsignedInt(5), true, true)
            .unwrap();
        let le9 = base
            .clone()
            .with_interval(&Value::UnsignedInt(9), true, false)
            .unwrap();

        // meet(x >= 2, x >= 5) keeps the tighter lower bound.
        let met = ge2.clone().intersect(&ge5).expect("compatible");
        assert_eq!(
            met.refinement().unwrap().interval,
            ge5.refinement().unwrap().interval,
        );

        // meet of a lower with an upper carries both sides.
        let both = ge5.clone().intersect(&le9).expect("compatible");
        let interval = both.refinement().unwrap().interval.clone().unwrap();
        assert!(interval.lower.is_some() && interval.upper.is_some());

        // join(x >= 2, x >= 5) keeps the weaker bound.
        let joined = ge2.clone().union(&ge5);
        assert_eq!(
            joined.refinement().unwrap().interval,
            ge2.refinement().unwrap().interval,
        );

        // Inclusion: `x >= 5` implies `x >= 2`, not vice versa.
        assert!(ge2.includes(&ge5));
        assert!(!ge5.includes(&ge2));

        // A numeric bound on a known non-numeric membership is an
        // empty meet.
        assert!(
            Type::from(ValueType::String)
                .with_interval(&Value::UnsignedInt(1), true, true)
                .is_none()
        );
        // A non-numeric bound never adapts, so it narrows membership
        // to the literal's own type...
        let narrowed = Type::from(Primitive::ALL)
            .with_interval(&Value::String("x".into()), true, true)
            .expect("string rows remain");
        assert_eq!(
            narrowed.primitive_part(),
            Primitive::from(ValueType::String)
        );
        assert!(narrowed.refinement().expect("refined").interval.is_some());
        // ...and meets empty against a membership that excludes it.
        assert!(
            base.clone()
                .with_interval(&Value::String("x".into()), true, true)
                .is_none()
        );
        // A non-comparable bound value is no constraint at all.
        let unchanged = base
            .with_interval(&Value::Boolean(true), true, true)
            .unwrap();
        assert!(unchanged.refinement().is_none());
    }

    /// A bound is made a float once, for the floats it is asked of: each is
    /// held as a comparison with the bound itself holds it, also where no
    /// float is the bound.
    #[dialog_common::test]
    fn it_holds_a_float_as_a_comparison_with_the_bound_does() {
        let past = (1_i128 << 53) + 1;
        let bounds = [
            Value::SignedInt(-3),
            Value::SignedInt(0),
            Value::SignedInt(past - 2),
            Value::SignedInt(1 - past),
            Value::SignedInt(past),
            Value::SignedInt(i128::MAX),
            Value::UnsignedInt(5),
            Value::UnsignedInt(past as u128),
            Value::UnsignedInt(u128::MAX),
            Value::Float(-0.0),
            Value::Float(5.5),
            Value::Float(f64::INFINITY),
            Value::String("5".into()),
        ];
        let floats = bounds
            .iter()
            .filter_map(|bound| match bound.clone().viewed_as(ValueType::Float) {
                Some(Value::Float(float)) => Some(float),
                _ => None,
            })
            .chain([
                f64::NAN,
                f64::NEG_INFINITY,
                (past - 1) as f64,
                (past + 1) as f64,
                5.0f64.next_down(),
            ]);
        for float in floats.map(Value::Float) {
            for bound in &bounds {
                for inclusive in [true, false] {
                    let order = ordering(&float, false, bound, true);
                    let held = |outside: Ordering| match order {
                        Some(Ordering::Equal) => inclusive,
                        Some(order) => order != outside,
                        None => !bound.data_type().is_number(),
                    };
                    for (lower, outside) in [(true, Ordering::Less), (false, Ordering::Greater)] {
                        let side = IntervalBound {
                            value_type: bound.data_type(),
                            encoded: encode_value_owned(bound),
                            inclusive,
                        };
                        assert_eq!(
                            Interval::bound(side, lower).holds(&float, false),
                            held(outside),
                            "{float:?} {bound:?} inclusive={inclusive} lower={lower}"
                        );
                    }
                }
            }
        }
    }

    /// Bounds of different number types meet by value, each kept as it was
    /// written, in any order and however often. Inclusion says such bounds
    /// are unrelated.
    #[dialog_common::test]
    fn it_meets_bounds_of_different_number_types_by_value() {
        let bounded = |bound: Value, inclusive: bool, lower: bool| {
            Type::from(Primitive::NUMERIC)
                .with_interval(&bound, inclusive, lower)
                .expect("a number bounds numbers")
        };
        let natural = |bound| bounded(Value::UnsignedInt(bound), false, false);
        let integer = |bound| bounded(Value::SignedInt(bound), true, false);
        let from = bounded(Value::UnsignedInt(1), true, true);
        let to = bounded(Value::Float(10.5), true, false);
        let met = from.intersect(&to).expect("they meet");
        assert_eq!(
            met.refinement().map(ToString::to_string).as_deref(),
            Some(">= UnsignedInt(1) & <= Float(10.5)")
        );
        assert!(!from.includes(&to));

        for (one, other, least) in [
            (natural(4), integer(-4), integer(-4)),
            // At one value the strict bound is the lesser.
            (integer(4), natural(4), natural(4)),
        ] {
            let met = one.intersect(&other).expect("they meet");
            assert_eq!(met, other.intersect(&one).expect("they meet"));
            assert_eq!(met, met.intersect(&one).expect("met again"));
            assert_eq!(met, met.intersect(&other).expect("met again"));
            assert_eq!(met.refinement(), least.refinement());
        }
    }

    #[dialog_common::test]
    fn primitive_singleton() {
        let s = Primitive::singleton(ValueType::String);
        assert!(s.contains(ValueType::String));
        assert!(!s.contains(ValueType::UnsignedInt));
        assert!(!s.contains_nothing());
        assert_eq!(s.as_singleton(), Some(ValueType::String));
    }

    #[dialog_common::test]
    fn primitive_intersect_overlap() {
        let s = Primitive::NUMERIC
            .intersect(Primitive::singleton(ValueType::UnsignedInt))
            .unwrap();
        assert_eq!(s.as_singleton(), Some(ValueType::UnsignedInt));
    }

    #[dialog_common::test]
    fn primitive_intersect_disjoint() {
        assert!(
            Primitive::singleton(ValueType::String)
                .intersect(Primitive::singleton(ValueType::Entity))
                .is_none()
        );
    }

    #[dialog_common::test]
    fn primitive_includes_self() {
        assert!(Primitive::ALL.includes(Primitive::ALL));
        assert!(Primitive::NUMERIC.includes(Primitive::singleton(ValueType::UnsignedInt)));
    }

    #[dialog_common::test]
    fn primitive_iter_skips_nothing() {
        let s = Primitive::NUMERIC.union(Primitive::NOTHING);
        let members: Vec<_> = s.iter().collect();
        assert_eq!(members.len(), 3);
        assert!(members.contains(&ValueType::UnsignedInt));
        assert!(members.contains(&ValueType::SignedInt));
        assert!(members.contains(&ValueType::Float));
        assert!(s.contains_nothing());
    }

    #[dialog_common::test]
    fn primitive_nothing_singleton_returns_none() {
        assert_eq!(Primitive::NOTHING.as_singleton(), None);
    }

    #[dialog_common::test]
    fn primitive_all_excludes_nothing() {
        assert!(!Primitive::ALL.contains_nothing());
        assert!(Primitive::ANY.contains_nothing());
        assert!(Primitive::ANY.includes(Primitive::ALL));
        assert!(Primitive::ANY.includes(Primitive::NOTHING));
    }

    #[dialog_common::test]
    fn primitive_serde_round_trip() {
        let s = Primitive::NUMERIC;
        let j = serde_json::to_string(&s).unwrap();
        let back: Primitive = serde_json::from_str(&j).unwrap();
        assert_eq!(s, back);
    }

    #[dialog_common::test]
    fn type_primitive_is_not_optional() {
        let t = p(ValueType::String);
        assert!(matches!(t, Type::Primitive(_)));
        assert!(!t.is_optional());
    }

    #[dialog_common::test]
    fn type_optional_widens_with_nothing() {
        let t = o(ValueType::String);
        assert!(t.is_optional());
        assert_eq!(t.as_value_type(), None);
        assert_eq!(t.primitive_part().as_singleton(), None);
        assert!(t.primitive_part().contains(ValueType::String));
        assert!(t.primitive_part().contains_nothing());
    }

    #[dialog_common::test]
    fn type_optional_is_idempotent() {
        let a = p(ValueType::String).optional();
        let b = a.clone().optional();
        assert_eq!(a, b);
    }

    #[dialog_common::test]
    fn type_serde_round_trip_primitive() {
        let t = p(ValueType::String);
        let j = serde_json::to_string(&t).unwrap();
        let back: Type = serde_json::from_str(&j).unwrap();
        assert_eq!(t, back);
    }

    #[dialog_common::test]
    fn type_serde_round_trip_optional() {
        let t = o(ValueType::Entity);
        let j = serde_json::to_string(&t).unwrap();
        let back: Type = serde_json::from_str(&j).unwrap();
        assert_eq!(t, back);
    }

    /// Equivalent types hash and compare equal regardless of how
    /// they were constructed.
    #[dialog_common::test]
    fn type_hash_is_stable_across_constructions() {
        let a = p(ValueType::String);
        let b = Type::from(Primitive::singleton(ValueType::String));
        let mut ha = DefaultHasher::new();
        let mut hb = DefaultHasher::new();
        a.hash(&mut ha);
        b.hash(&mut hb);
        assert_eq!(ha.finish(), hb.finish());
        assert_eq!(a, b);
    }

    /// Intersection and union reduce to primitive-part set algebra
    /// when no refinements are involved.
    #[dialog_common::test]
    fn intersect_and_union_are_primitive_set_algebra() {
        let numeric = Type::from(Primitive::NUMERIC);
        let uint = Type::from(ValueType::UnsignedInt);
        let met = numeric.intersect(&uint).expect("overlap");
        assert_eq!(met.as_value_type(), Some(ValueType::UnsignedInt));

        let string = Type::from(ValueType::String);
        assert!(uint.intersect(&string).is_none(), "disjoint memberships");

        let joined = uint.union(&string);
        assert!(joined.primitive_part().contains(ValueType::UnsignedInt));
        assert!(joined.primitive_part().contains(ValueType::String));
        assert!(joined.includes(&uint));
        assert!(joined.includes(&string));
    }

    #[dialog_common::test]
    fn nothing_constructor_yields_only_nothing() {
        let t = Type::nothing();
        assert!(t.is_optional());
        assert_eq!(t.primitive_part().as_singleton(), None);
        assert_eq!(t.as_value_type(), None);
    }

    #[dialog_common::test]
    fn as_value_type_unique_singleton() {
        assert_eq!(
            p(ValueType::String).as_value_type(),
            Some(ValueType::String)
        );
        assert_eq!(o(ValueType::String).as_value_type(), None);
        assert_eq!(Type::from(Primitive::NUMERIC).as_value_type(), None);
    }

    /// A refinement stays within seven words. Each term a plan moves
    /// holds one inline, so one constraint more, put beside the others,
    /// would be paid by the rules that do not use it.
    #[cfg(target_pointer_width = "64")]
    #[dialog_common::test]
    fn it_keeps_a_refinement_within_seven_words() {
        assert!(size_of::<Refinement>() <= 56);
    }

    /// `with_prefix` narrows membership to the TEXTUAL kinds and
    /// attaches the refinement; non-textual membership is an empty
    /// meet.
    #[dialog_common::test]
    fn with_prefix_narrows_to_textual() {
        let refined = Type::from(Primitive::ALL)
            .with_prefix("did:")
            .expect("textual members remain");
        assert_eq!(refined.primitive_part(), Primitive::TEXTUAL);
        assert_eq!(
            refined.refinement().expect("refined").prefix.as_deref(),
            Some("did:")
        );

        assert!(
            Type::from(Primitive::NUMERIC).with_prefix("did:").is_none(),
            "no numeric value has a lexical form"
        );
        assert_eq!(
            Type::from(ValueType::String).with_prefix(""),
            Some(Type::from(ValueType::String)),
            "an empty prefix is no refinement"
        );
    }

    /// The meet of two refined types takes the stronger prefix;
    /// disjoint prefixes are an empty meet.
    #[dialog_common::test]
    fn refined_intersect_takes_the_stronger_prefix() {
        let did = Type::from(ValueType::Entity).with_prefix("did:").unwrap();
        let did_key = Type::from(ValueType::Entity)
            .with_prefix("did:key:")
            .unwrap();
        let met = did.intersect(&did_key).expect("compatible prefixes");
        assert_eq!(
            met.refinement().unwrap().prefix.as_deref(),
            Some("did:key:")
        );

        let http = Type::from(ValueType::Entity).with_prefix("http:").unwrap();
        assert!(
            did.intersect(&http).is_none(),
            "no value starts with both prefixes"
        );

        let unrefined = Type::from(Primitive::TEXTUAL);
        let met = did.intersect(&unrefined).expect("memberships overlap");
        assert_eq!(
            met.refinement().unwrap().prefix.as_deref(),
            Some("did:"),
            "the refinement survives a meet with an unrefined side"
        );
        assert_eq!(met.primitive_part().as_singleton(), Some(ValueType::Entity));
    }

    /// The join weakens: common prefix when there is one, no
    /// refinement otherwise (including against an unrefined side).
    #[dialog_common::test]
    fn refined_union_weakens() {
        let a = Type::from(ValueType::String)
            .with_prefix("user/admin")
            .unwrap();
        let b = Type::from(ValueType::String)
            .with_prefix("user/guest")
            .unwrap();
        let joined = a.union(&b);
        assert_eq!(
            joined.refinement().unwrap().prefix.as_deref(),
            Some("user/")
        );

        let unrefined = Type::from(ValueType::String);
        assert_eq!(
            a.union(&unrefined),
            Type::from(ValueType::String),
            "a join with an unrefined side sheds the refinement"
        );

        let disjoint = Type::from(ValueType::String).with_prefix("group/").unwrap();
        assert!(
            a.union(&disjoint).refinement().is_none(),
            "no common prefix, no refinement"
        );
    }

    /// Inclusion: the more-refined side is the subtype.
    #[dialog_common::test]
    fn refined_includes_is_constraint_ordered() {
        let did = Type::from(ValueType::Entity).with_prefix("did:").unwrap();
        let did_key = Type::from(ValueType::Entity)
            .with_prefix("did:key:")
            .unwrap();
        let unrefined = Type::from(ValueType::Entity);

        assert!(did.includes(&did_key), "longer prefix is more constrained");
        assert!(!did_key.includes(&did));
        assert!(unrefined.includes(&did), "unrefined over-approximates");
        assert!(!did.includes(&unrefined));
    }

    /// `admits` enforces the refinement against the value's lexical
    /// form — membership alone is not enough.
    #[dialog_common::test]
    fn refined_admits_checks_lexical_form() {
        let refined = Type::from(Primitive::TEXTUAL).with_prefix("user/").unwrap();
        assert!(refined.admits(&Value::String("user/name".into())));
        assert!(!refined.admits(&Value::String("group/name".into())));
        assert!(!refined.admits(&Value::UnsignedInt(7)));
    }

    /// Refined types survive serde.
    #[dialog_common::test]
    fn refined_serde_round_trip() {
        let t = Type::from(ValueType::Entity)
            .with_prefix("did:key:")
            .unwrap();
        let j = serde_json::to_string(&t).unwrap();
        let back: Type = serde_json::from_str(&j).unwrap();
        assert_eq!(t, back);
    }

    fn concept(uri: &str) -> ConceptRef {
        ConceptRef(uri.to_string())
    }

    /// `with_conformance` narrows membership to Entity (keeping the
    /// `Nothing` bit for optional fields) and rejects memberships
    /// with no entity in them.
    #[dialog_common::test]
    fn with_conformance_narrows_to_entity() {
        let person = concept("concept:person");
        let refined = Type::from(Primitive::ALL)
            .with_conformance(person.clone())
            .expect("Entity is a member");
        assert_eq!(
            refined.primitive_part().as_singleton(),
            Some(ValueType::Entity)
        );
        assert!(refined.refinement().unwrap().conforms.contains(&person));

        let optional = Type::from(ValueType::Entity)
            .optional()
            .with_conformance(person.clone())
            .expect("optional entity remains inhabited");
        assert!(
            optional.primitive_part().contains_nothing(),
            "the Nothing bit rides along"
        );

        assert!(
            Type::from(Primitive::NUMERIC)
                .with_conformance(person)
                .is_none(),
            "no numeric value is an entity"
        );
    }

    /// The meet unions conformance sets (the value must satisfy both
    /// sides); the join intersects them (only what both sides imply
    /// survives).
    #[dialog_common::test]
    fn conformance_meet_unions_join_intersects() {
        let person = concept("concept:person");
        let employee = concept("concept:employee");
        let a = Type::from(ValueType::Entity)
            .with_conformance(person.clone())
            .unwrap();
        let b = Type::from(ValueType::Entity)
            .with_conformance(employee.clone())
            .unwrap();

        let met = a.intersect(&b).expect("memberships overlap");
        let conforms = &met.refinement().unwrap().conforms;
        assert!(conforms.contains(&person) && conforms.contains(&employee));

        assert!(
            a.union(&b).refinement().is_none(),
            "disjoint conformance sets imply nothing in common"
        );
        let both = a.clone().with_conformance(employee).unwrap();
        assert_eq!(
            both.union(&a),
            a,
            "the join keeps exactly the shared concepts"
        );
    }

    /// Inclusion: a larger conformance set is more constrained, so
    /// the superset side is the subtype.
    #[dialog_common::test]
    fn conformance_includes_is_subset_ordered() {
        let person = concept("concept:person");
        let a = Type::from(ValueType::Entity)
            .with_conformance(person.clone())
            .unwrap();
        let both = a
            .clone()
            .with_conformance(concept("concept:employee"))
            .unwrap();
        let unrefined = Type::from(ValueType::Entity);

        assert!(a.includes(&both), "more concepts is more constrained");
        assert!(!both.includes(&a));
        assert!(unrefined.includes(&a), "unrefined over-approximates");
        assert!(!a.includes(&unrefined));

        let prefixed = a.clone().with_prefix("did:").unwrap();
        assert!(
            a.includes(&prefixed) && !prefixed.includes(&a),
            "both halves participate in the ordering"
        );
    }

    /// Conformance is not row-checkable ("facts exist" is not a
    /// property of the scalar): `admits` enforces only the prefix
    /// half, enforcement of conformance is the desugared premises'
    /// job.
    #[dialog_common::test]
    fn conformance_is_not_row_checked() {
        let refined = Type::from(ValueType::Entity)
            .with_conformance(concept("concept:person"))
            .unwrap();
        let entity = Value::Entity("did:key:z6Mk".parse().expect("valid entity"));
        assert!(
            refined.admits(&entity),
            "any entity passes the row-local check"
        );
        assert!(
            !refined.admits(&Value::UnsignedInt(7)),
            "membership still applies"
        );
    }

    /// Conformance survives serde, and the extended [`Refinement`]
    /// still reads the prefix-only wire shape older peers produce.
    #[dialog_common::test]
    fn conformance_serde_round_trip_and_wire_compat() {
        let t = Type::from(ValueType::Entity)
            .with_conformance(concept("concept:person"))
            .unwrap()
            .with_prefix("did:")
            .unwrap();
        let j = serde_json::to_string(&t).unwrap();
        let back: Type = serde_json::from_str(&j).unwrap();
        assert_eq!(t, back);

        let old = Type::from(ValueType::Entity).with_prefix("did:").unwrap();
        let old_wire = serde_json::to_string(&old).unwrap();
        assert!(
            !old_wire.contains("conforms"),
            "an empty conformance set stays off the wire"
        );
        let read: Type = serde_json::from_str(&old_wire).unwrap();
        assert_eq!(read, old);
    }

    /// `with_name_shape` narrows membership to Symbol (keeping the
    /// `Nothing` bit for optional fields) and rejects memberships
    /// with no symbol in them.
    #[dialog_common::test]
    fn with_name_shape_narrows_to_symbol() {
        let refined = Type::from(Primitive::ALL)
            .with_name_shape(NameShape::Position)
            .expect("Symbol is a member");
        assert_eq!(
            refined.primitive_part().as_singleton(),
            Some(ValueType::Symbol)
        );

        let optional = Type::from(ValueType::Symbol)
            .optional()
            .with_name_shape(NameShape::Symbol)
            .expect("optional symbol remains inhabited");
        assert!(
            optional.primitive_part().contains_nothing(),
            "the Nothing bit rides along"
        );

        assert!(
            Type::from(Primitive::NUMERIC)
                .with_name_shape(NameShape::Symbol)
                .is_none(),
            "no numeric value has a name half"
        );
    }

    /// An attribute name is a symbol or a position, never both: the
    /// meet of conflicting shapes is empty, a one-sided shape rides
    /// along, and the join keeps the shape only when both sides pin
    /// the same one.
    #[dialog_common::test]
    fn name_shape_meet_requires_agreement_join_requires_both() {
        let entries = Type::from(ValueType::Symbol)
            .with_name_shape(NameShape::Symbol)
            .unwrap();
        let members = Type::from(ValueType::Symbol)
            .with_name_shape(NameShape::Position)
            .unwrap();

        assert!(
            entries.intersect(&members).is_none(),
            "conflicting shapes admit nothing"
        );
        assert_eq!(entries.intersect(&entries), Some(entries.clone()));

        let domain = Type::from(ValueType::Symbol)
            .with_prefix("todo.list/")
            .unwrap();
        let met = domain
            .intersect(&members)
            .expect("one-sided shape rides along");
        let refinement = met.refinement().unwrap();
        assert_eq!(refinement.prefix.as_deref(), Some("todo.list/"));
        assert_eq!(refinement.name_shape, Some(NameShape::Position));

        assert!(
            entries.union(&members).refinement().is_none(),
            "disagreeing shapes imply nothing in common"
        );
        assert_eq!(entries.union(&entries), entries);
    }

    /// Inclusion: pinning a shape is more constrained, and the two
    /// pinned shapes are unordered against each other.
    #[dialog_common::test]
    fn name_shape_includes_is_constraint_ordered() {
        let any_name = Type::from(ValueType::Symbol);
        let entries = any_name.clone().with_name_shape(NameShape::Symbol).unwrap();
        let members = any_name
            .clone()
            .with_name_shape(NameShape::Position)
            .unwrap();

        assert!(any_name.includes(&members), "unrefined over-approximates");
        assert!(!members.includes(&any_name));
        assert!(!members.includes(&entries) && !entries.includes(&members));

        let domain_members = members.clone().with_prefix("todo.list/").unwrap();
        assert!(
            members.includes(&domain_members) && !domain_members.includes(&members),
            "both halves participate in the ordering"
        );
    }

    /// The name-shape half of `admits` is row-checkable: it
    /// classifies by the attribute's name half alone, and declines
    /// a legacy name that parses as neither shape rather than
    /// misclassify.
    #[dialog_common::test]
    fn name_shape_admits_classifies_attribute_names() {
        let entries = Type::from(ValueType::Symbol)
            .with_name_shape(NameShape::Symbol)
            .unwrap();
        let members = Type::from(ValueType::Symbol)
            .with_name_shape(NameShape::Position)
            .unwrap();

        let entry = Value::Symbol("todo.list/title".parse().expect("valid attribute"));
        let member = Value::Symbol("todo.list/N".parse().expect("valid attribute"));
        let legacy = Value::Symbol("person/display_name".parse().expect("valid attribute"));

        assert!(entries.admits(&entry) && !entries.admits(&member));
        assert!(members.admits(&member) && !members.admits(&entry));
        assert!(
            !entries.admits(&legacy) && !members.admits(&legacy),
            "a name outside the strict vocabulary satisfies no shape"
        );
        assert!(
            !members.admits(&Value::String("todo.list/N".into())),
            "only attribute values have name halves"
        );
    }

    /// Name shapes survive serde, and a shape-free refinement's
    /// wire form is unchanged, so older peers' payloads still read.
    #[dialog_common::test]
    fn name_shape_serde_round_trip_and_wire_compat() {
        let t = Type::from(ValueType::Symbol)
            .with_prefix("todo.list/")
            .unwrap()
            .with_name_shape(NameShape::Position)
            .unwrap();
        let j = serde_json::to_string(&t).unwrap();
        let back: Type = serde_json::from_str(&j).unwrap();
        assert_eq!(t, back);

        let old = Type::from(ValueType::Symbol)
            .with_prefix("todo.list/")
            .unwrap();
        let old_wire = serde_json::to_string(&old).unwrap();
        assert!(
            !old_wire.contains("name_shape"),
            "an absent shape stays off the wire"
        );
        let read: Type = serde_json::from_str(&old_wire).unwrap();
        assert_eq!(read, old);
    }

    /// A sized number type kind reads a row through the view: it filters
    /// what is out of range, and two views meet to the numbers both read.
    #[dialog_common::test]
    fn views_read_rows_by_range() {
        let byte = p(ValueType::U8);
        assert_eq!(byte.view(Value::SignedInt(300)), None);
        assert_eq!(byte.view(Value::SignedInt(5)), Some(Value::UnsignedInt(5)));
        assert_eq!(byte.view(Value::Float(2.7)), Some(Value::UnsignedInt(2)));
        assert_eq!(byte.view(Value::String("5".into())), None);

        // `natural:16` and `integer:8` together read 0 to 127, which no one view is.
        let both = p(ValueType::U16)
            .intersect(&p(ValueType::I8))
            .expect("they overlap");
        assert_eq!(both.view(Value::SignedInt(-5)), None);
        assert!(
            both.view(Value::SignedInt(100))
                .is_some_and(|read| read.same_number(&Value::UnsignedInt(100)))
        );
        assert_eq!(both.view(Value::SignedInt(200)), None);

        // A view nested in another drops the wider one from a meet.
        let narrow = p(ValueType::U8)
            .intersect(&p(ValueType::U16))
            .expect("nested");
        assert_eq!(narrow, p(ValueType::U8));
        assert!(p(ValueType::U16).includes(&p(ValueType::U8)));
        assert!(!p(ValueType::U8).includes(&p(ValueType::U16)));
    }

    /// Views survive the kind wire format.
    #[dialog_common::test]
    fn views_round_trip_through_the_wire() {
        for kind in [
            p(ValueType::U8),
            p(ValueType::U16)
                .intersect(&p(ValueType::I8))
                .expect("overlap"),
        ] {
            let json = wire::encode(&kind);
            assert_eq!(wire::decode(&json).expect("decodes"), kind, "{json}");
        }
    }

    /// The sized floats earlier releases wrote are read as `float:`, as a
    /// type and among the views of one, and a type that sizes nothing is
    /// no view.
    #[dialog_common::test]
    fn it_reads_the_sized_floats_of_earlier_releases() -> Result<(), serde_json::Error> {
        for sized in [SizedFloat::Single, SizedFloat::Double] {
            let views: Views = serde_json::from_value(serde_json::json!([sized.uri()]))?;
            assert!(views.is_empty());
            let kind: ValueType = serde_json::from_value(serde_json::json!(sized.uri()))?;
            assert_eq!(kind, ValueType::Float);
        }
        let text: Result<Views, _> = serde_json::from_value(serde_json::json!(["text:"]));
        assert!(text.is_err_and(|error| error.to_string().contains("not a sized number type")));
        Ok(())
    }
}
