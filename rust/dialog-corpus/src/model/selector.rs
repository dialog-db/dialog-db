#![allow(private_bounds)]

//! Domain module for the [`Selector`]

use std::cmp::Ordering;
use std::hash::{Hash, Hasher};
use std::marker::PhantomData;
use std::str::FromStr as _;
use std::sync::Arc;

use crate::{Entity, Name, NameShape, Relation, Symbol, Value, ValueDataType};

/// A marker type that represents a totally open-ended [`Selector`]
#[derive(Clone)]
pub struct Unconstrained;
impl SelectorState for Unconstrained {}

/// A marker type that represents an [`Selector`] that is constrained
/// by at least the attribute, entity or value part of a triple.
#[derive(Debug, Clone)]
pub struct Constrained;
impl SelectorState for Constrained {}

trait SelectorState {}

/// A one-sided bound on a [`Value`]: the bounding value and whether the bound
/// itself is included. Used for the value range constraints
/// ([`Selector::is_at_least`] and friends).
#[derive(Debug, Clone)]
pub struct ValueBound {
    /// The bounding value.
    pub value: Value,
    /// Whether the bound is inclusive (`>=` / `<=`) rather than exclusive
    /// (`>` / `<`).
    pub inclusive: bool,
    /// Whether the bound compares every number as it is, rather than
    /// reading each through the lens its type names: an integer bound sees
    /// 34.5 as 34, and a natural bound does not see -3 (see
    /// [`Selector::across_numbers`]).
    pub across: bool,
    /// Whether the caller filters each row itself, and the bound is only here
    /// to narrow the scan. A number read through a lens can come from any
    /// number type, so such a bound can narrow only a tree that keys every
    /// number in one band (see [`Selector::narrowing_numbers`]).
    pub narrowing: bool,
    /// The bound as a number-band key encodes it. The scan sets it when it
    /// fits the selector to a tree that keys numbers in one band
    /// ([`Selector::for_manifest`]), so each row is compared with
    /// these bytes rather than encoding the bound per row; leave it `None`.
    pub encoded: Option<Vec<u8>>,
}

impl ValueBound {
    /// The number type this bound reads rows through before comparing, if
    /// any: its own type, for a natural or an integer bound that is not
    /// across number types. A float bound reads every number as a float,
    /// which is the number as it is, and a bound across number types
    /// compares as it is, so neither needs a lens.
    pub fn lens(&self) -> Option<ValueDataType> {
        if self.across {
            return None;
        }
        match self.value.data_type().storage() {
            view @ (ValueDataType::UnsignedInt | ValueDataType::SignedInt) => Some(view),
            _ => None,
        }
    }

    /// The value a number-band scan ends at when this is the upper bound: the
    /// bound itself, or the next whole number for an inclusive bound read
    /// through an integer lens, which admits every number that floors to the
    /// bound (`at_most(2)` sees 2.5 as 2, and 2.5 is keyed above 2). The
    /// per-row check keeps the result exact.
    pub fn upper_edge(&self) -> Value {
        match (&self.value, self.inclusive && self.lens().is_some()) {
            (Value::UnsignedInt(natural), true) => {
                Value::UnsignedInt(natural.checked_add(1).unwrap_or(*natural))
            }
            (Value::SignedInt(integer), true) => {
                Value::SignedInt(integer.checked_add(1).unwrap_or(*integer))
            }
            (value, _) => value.clone(),
        }
    }
}

/// A one-sided bound on an attribute: the bounding text and whether the
/// bound itself is included. Used for the attribute range constraints
/// ([`Selector::the_at_least`] and friends).
///
/// Attributes order by their bytes, in every index. The bound is free text,
/// not a [`Relation`]: it need not name an attribute that can be stored, so
/// a bare `domain/` is a bound below every attribute of that domain.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AttributeBound {
    /// The bounding attribute text.
    pub attribute: String,
    /// Whether the bound is inclusive (`>=` / `<=`) rather than exclusive
    /// (`>` / `<`).
    pub inclusive: bool,
}

/// The bounds of an attribute range, either of which may be open.
#[derive(Debug, Clone, Default)]
struct AttributeRange {
    /// `>=` (or `>`, when not inclusive) this.
    lower: Option<AttributeBound>,
    /// `<=` (or `<`, when not inclusive) this.
    upper: Option<AttributeBound>,
}

impl AttributeBound {
    /// Whether an attribute, by its bytes, lies on the admitted side of
    /// this bound: at or above it for a lower bound, at or below it for an
    /// upper one, and never at it when the bound is exclusive.
    pub fn admits(&self, attribute: &[u8], lower: bool) -> bool {
        match attribute.cmp(self.attribute.as_bytes()) {
            Ordering::Equal => self.inclusive,
            Ordering::Greater => lower,
            Ordering::Less => !lower,
        }
    }
}

/// The basic query system for selecting [`Fact`]s from a fact index.
/// You can assign its fields directly, but for convenience and ergonomics it is
/// also possible to construct it incrementally with the `the`, `of` and `is`
/// methods.
///
/// When a field is specified, all [`Fact`]s that are selected will share
/// the same field value.
///
/// Note that when all fields of the [`Selector`] are `None`, it implies
/// that all [`Fact`]s in the index should be selected (this can
/// be very slow and is often not what you want). To avoid this, always be sure
/// to specify at least one field of the [`Selector`] before submitting
/// a query!
///
/// A layer constrains a selector too ([`Selector::only_in`]): one naming
/// a layer and nothing else reads every [`Fact`] of that layer.
#[derive(Debug, Clone)]
pub struct Selector<State>
where
    State: SelectorState,
{
    entity: Option<Entity>,
    attribute: Option<Relation>,
    value: Option<Value>,

    /// Prefix bound on the entity URI: selected [`Fact`]s'
    /// entities must have URIs beginning with this string. The
    /// entity key stores the full URI raw, so this bound is an
    /// exact key range.
    entity_prefix: Option<String>,
    /// Prefix bound on the attribute name: selected [`Fact`]s'
    /// attributes must have names beginning with this string. The
    /// attribute key stores the full (64-byte-capped) name raw, so
    /// this bound is an exact key range.
    attribute_prefix: Option<String>,
    /// Filter on the name half of the attribute: selected
    /// [`Fact`]s' attributes must have this exact name after the
    /// `/` delimiter, in any domain. A name alone does not describe a
    /// contiguous key range, so it is a per-entry filter; combined
    /// with [`Selector::with_domain`] the builder tightens it
    /// to an exact attribute.
    attribute_name: Option<Name>,
    /// Constraint on the shape of the attribute's name half:
    /// selected [`Fact`]s' attributes must be named by a symbol
    /// (dictionary entries) or by a position (ordered members).
    /// The shapes' first-byte classes are contiguous and disjoint
    /// (`A`–`Z` below `a`–`z`), so combined with a whole-domain
    /// [`Selector::with_domain`] prefix this narrows the
    /// scan to the matching half of the domain's key range; on any
    /// other selector shape it is a per-entry filter. The
    /// classification is coarse (first byte only, matching the
    /// range bytes); strict [`Name`] vocabulary enforcement is the
    /// consumer's re-check.
    name_shape: Option<NameShape>,
    /// A range of the attribute: selected [`Fact`]s' attributes must lie
    /// between its bounds, in the order of their bytes. Every index keys the
    /// attribute by its raw bytes, so this is a key range bound: under one
    /// entity it bounds the entity index to a part of that entity's facts,
    /// which is how a scan reads a window of a keyed collection.
    /// Exclusivity is enforced by the per-entry re-check. Boxed, so that a
    /// selector with no range, which is nearly every one, stays as small as
    /// it was.
    attribute_range: Option<Box<AttributeRange>>,
    /// Prefix bound on the value: selected [`Fact`]s' values must
    /// be strings beginning with this string. The M3 value-in-key
    /// format stores the value order-preservingly in the VAE index, so
    /// this is an exact key range over the value dimension. Spilled
    /// values participate through the leading bytes their key carries:
    /// a prefix within that in-key prefix decides from the key alone,
    /// and a longer one loads the value and post-filters. A prefix
    /// containing a NUL byte cannot match past the NUL (the inline
    /// payload escapes `0x00`).
    value_prefix: Option<String>,
    /// Lower bound on the value: selected [`Fact`]s' values must be
    /// `>=` (or `>`, when not inclusive) this. The value sorts
    /// order-preservingly in the VAE index, so this is a key range bound;
    /// exclusivity is enforced by the per-entry re-check.
    value_lower: Option<ValueBound>,
    /// Upper bound on the value: selected [`Fact`]s' values must be
    /// `<=` (or `<`, when not inclusive) this.
    value_upper: Option<ValueBound>,
    /// The layer selected [`Fact`]s must be read from, when a read is over
    /// several. A store holding one layer ignores it; a read over several
    /// takes rows from this one alone.
    layer: Option<Entity>,
    /// The layers selected [`Fact`]s must be read from, when a read is
    /// over several: ranked, in precedence order ([`Selector::among_layers`]),
    /// or not ([`Selector::within_layers`]). Shared, and `None` for nearly
    /// every selector, so a selector that lists none stays as small as it
    /// was but for the pointer.
    layers: Option<Arc<Listed>>,
    state_type: PhantomData<State>,
}

/// The layers a selector lists ([`Selector::layers`]), and whether they
/// are ranked.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Listed {
    layers: Vec<Entity>,
    ranked: bool,
}

impl Default for Selector<Unconstrained> {
    fn default() -> Self {
        Self::new()
    }
}

/// A selector's constraints in a form that can be compared and hashed: a
/// [`Value`] has no equality or hash of its own (floats), so values are
/// taken by their order-preserving key encoding, which is also exactly
/// what decides the key range the selector scans.
#[derive(PartialEq, Eq, Hash)]
struct SelectorIdentity<'a> {
    entity: Option<&'a Entity>,
    attribute: Option<&'a Relation>,
    value: Option<Vec<u8>>,
    entity_prefix: Option<&'a str>,
    attribute_prefix: Option<&'a str>,
    attribute_name: Option<&'a Name>,
    name_shape: Option<NameShape>,
    attribute_lower: Option<&'a AttributeBound>,
    attribute_upper: Option<&'a AttributeBound>,
    value_prefix: Option<&'a str>,
    value_lower: Option<(Vec<u8>, bool)>,
    value_upper: Option<(Vec<u8>, bool)>,
    layer: Option<&'a Entity>,
    layers: Option<&'a Listed>,
}

impl<State> Selector<State>
where
    State: SelectorState,
{
    fn identity(&self) -> SelectorIdentity<'_> {
        let bound = |bound: &Option<ValueBound>| {
            bound
                .as_ref()
                .map(|bound| (crate::encode_value_owned(&bound.value), bound.inclusive))
        };
        SelectorIdentity {
            entity: self.entity.as_ref(),
            attribute: self.attribute.as_ref(),
            value: self.value.as_ref().map(crate::encode_value_owned),
            entity_prefix: self.entity_prefix.as_deref(),
            attribute_prefix: self.attribute_prefix.as_deref(),
            attribute_name: self.attribute_name.as_ref(),
            name_shape: self.name_shape,
            attribute_lower: self.attribute_lower(),
            attribute_upper: self.attribute_upper(),
            value_prefix: self.value_prefix.as_deref(),
            value_lower: bound(&self.value_lower),
            value_upper: bound(&self.value_upper),
            layer: self.layer.as_ref(),
            layers: self.layers.as_deref(),
        }
    }
}

/// Two selectors are equal when they select the same facts: every
/// constraint agrees, values compared by their key encoding. This is what
/// lets a queue of speculative preloads hold one entry per range.
impl<State> PartialEq for Selector<State>
where
    State: SelectorState,
{
    fn eq(&self, other: &Self) -> bool {
        self.identity() == other.identity()
    }
}

impl<State> Eq for Selector<State> where State: SelectorState {}

impl<State> Hash for Selector<State>
where
    State: SelectorState,
{
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.identity().hash(state);
    }
}

impl Selector<Unconstrained> {
    /// Construct a new, unconstrained [`Selector`]. It will need to be
    /// constrained (by configuring at least an entity, attribute or value)
    /// before it can be used.
    pub fn new() -> Self {
        Self {
            entity: None,
            attribute: None,
            value: None,
            entity_prefix: None,
            attribute_prefix: None,
            attribute_name: None,
            name_shape: None,
            attribute_range: None,
            value_prefix: None,
            value_lower: None,
            value_upper: None,
            layer: None,
            layers: None,
            state_type: PhantomData,
        }
    }
}

impl<State> Selector<State>
where
    State: SelectorState,
{
    /// The cells this selector reads from: its entity and attribute
    /// bounds alone, with every bound on the value dropped. `None` when
    /// it bounds only the value, and so reads from every cell.
    pub fn cells(&self) -> Option<Selector<Constrained>> {
        if self.entity.is_none()
            && self.attribute.is_none()
            && self.entity_prefix.is_none()
            && self.attribute_prefix.is_none()
            && self.attribute_name.is_none()
            && self.name_shape.is_none()
            && self.attribute_range.is_none()
        {
            return None;
        }
        Some(Selector {
            entity: self.entity.clone(),
            attribute: self.attribute.clone(),
            value: None,
            entity_prefix: self.entity_prefix.clone(),
            attribute_prefix: self.attribute_prefix.clone(),
            attribute_name: self.attribute_name.clone(),
            name_shape: self.name_shape,
            attribute_range: self.attribute_range.clone(),
            value_prefix: None,
            value_lower: None,
            value_upper: None,
            layer: self.layer.clone(),
            layers: self.layers.clone(),
            state_type: PhantomData,
        })
    }

    /// The [`Entity`] (or subject) that selected [`Fact`]s should refer to
    pub fn entity(&self) -> Option<&Entity> {
        self.entity.as_ref()
    }

    /// The [`Relation`] (or predicate) used in any selected [`Fact`]s
    pub fn attribute(&self) -> Option<&Relation> {
        self.attribute.as_ref()
    }

    /// The [`Value`] (or object) that selected [`Fact`]s should refer to.
    pub fn value(&self) -> Option<&Value> {
        self.value.as_ref()
    }

    /// The prefix bound on entity URIs, if any
    pub fn entity_prefix(&self) -> Option<&str> {
        self.entity_prefix.as_deref()
    }

    /// The prefix bound on attribute names, if any
    pub fn attribute_prefix(&self) -> Option<&str> {
        self.attribute_prefix.as_deref()
    }

    /// The filter on the name half of attributes, if any
    pub fn attribute_name(&self) -> Option<&Name> {
        self.attribute_name.as_ref()
    }

    /// The constraint on the shape of attributes' name halves, if any
    pub fn name_shape(&self) -> Option<NameShape> {
        self.name_shape
    }

    /// The lower bound on attributes, if any
    pub fn attribute_lower(&self) -> Option<&AttributeBound> {
        self.attribute_range.as_ref()?.lower.as_ref()
    }

    /// The upper bound on attributes, if any
    pub fn attribute_upper(&self) -> Option<&AttributeBound> {
        self.attribute_range.as_ref()?.upper.as_ref()
    }

    /// The prefix bound on values, if any
    pub fn value_prefix(&self) -> Option<&str> {
        self.value_prefix.as_deref()
    }

    /// The lower bound on values, if any
    pub fn value_lower(&self) -> Option<&ValueBound> {
        self.value_lower.as_ref()
    }

    /// The upper bound on values, if any
    pub fn value_upper(&self) -> Option<&ValueBound> {
        self.value_upper.as_ref()
    }

    /// The layer selected [`Fact`]s are read from, when one is named.
    pub fn layer(&self) -> Option<&Entity> {
        self.layer.as_ref()
    }

    /// Read from `layer` alone, where a read is over several layers. It
    /// constrains no key range, so it leaves the selector's state as it
    /// is.
    pub fn in_layer(mut self, layer: Entity) -> Selector<State> {
        self.layer = Some(layer);
        self
    }

    /// The layers selected [`Fact`]s are read from, when the selector
    /// lists them: in precedence order, the first listed ranking highest,
    /// when it [ranks them](Self::ranks_layers).
    pub fn layers(&self) -> Option<&[Entity]> {
        self.layers
            .as_deref()
            .map(|listed| listed.layers.as_slice())
    }

    /// Whether the layers the selector lists are ranked
    /// ([`among_layers`](Self::among_layers)) rather than a set
    /// ([`within_layers`](Self::within_layers)).
    pub fn ranks_layers(&self) -> bool {
        self.layers.as_deref().is_some_and(|listed| listed.ranked)
    }

    /// Read from `layers` alone, where a read is over several layers, as
    /// a set: a read over several takes the rows of these layers alone,
    /// and a claim two of them hold comes out once from each, as a read
    /// asking where each row came from reads two rows. A layer listed
    /// that the read does not hold contributes nothing. It constrains no
    /// key range, so it leaves the selector's state as it is.
    pub fn within_layers(mut self, layers: Vec<Entity>) -> Selector<State> {
        self.layers = Some(Arc::new(Listed {
            layers,
            ranked: false,
        }));
        self
    }

    /// Read from `layers` alone, where a read is over several layers,
    /// listed in precedence order: the first ranks highest. A read over
    /// several takes the rows of these layers alone, and a claim two of
    /// them hold comes out once, as the row of the one listed first, so
    /// a reader electing by rank reads each claim where it ranks
    /// highest. A layer listed that the read does not hold contributes
    /// nothing. Like [`in_layer`](Self::in_layer) it constrains no key
    /// range, so it leaves the selector's state as it is.
    pub fn among_layers(mut self, layers: Vec<Entity>) -> Selector<State> {
        self.layers = Some(Arc::new(Listed {
            layers,
            ranked: true,
        }));
        self
    }

    /// Whether a read over several layers takes rows from `layer`: the
    /// layer the selector names, or one it lists, or any when it does
    /// neither.
    pub fn reads_layer(&self, layer: &Entity) -> bool {
        self.layer.as_ref().is_none_or(|named| named == layer)
            && self
                .layers
                .as_deref()
                .is_none_or(|listed| listed.layers.contains(layer))
    }

    /// Read every [`Fact`] of `layer`, and nothing of any other: like
    /// [`in_layer`](Self::in_layer), but the layer alone constrains the
    /// selector, so a selector naming nothing else is a scan of the whole
    /// layer. A read over several layers takes that layer's rows alone,
    /// which for a layer held in memory is cheap. A store holding one
    /// layer reads all it holds, which for a tree is a scan of the whole
    /// entity index: naming the primary, or a layer kept as a tree, so is
    /// legal but costs what reading the whole tree costs.
    pub fn only_in(self, layer: Entity) -> Selector<Constrained> {
        Selector::<Constrained> {
            entity: self.entity,
            attribute: self.attribute,
            value: self.value,
            entity_prefix: self.entity_prefix,
            attribute_prefix: self.attribute_prefix,
            attribute_name: self.attribute_name,
            name_shape: self.name_shape,
            value_prefix: self.value_prefix,
            value_lower: self.value_lower,
            attribute_range: self.attribute_range,
            value_upper: self.value_upper,
            layer: Some(layer),
            layers: self.layers,
            state_type: PhantomData,
        }
    }

    /// Set the [`Relation`] field (the predicate) of the [`Selector`]
    pub fn the(self, attribute: Relation) -> Selector<Constrained> {
        Selector::<Constrained> {
            attribute: Some(attribute),
            entity: self.entity,
            value: self.value,
            entity_prefix: self.entity_prefix,
            attribute_prefix: self.attribute_prefix,
            attribute_name: self.attribute_name,
            name_shape: self.name_shape,
            attribute_range: self.attribute_range,
            value_prefix: self.value_prefix,
            value_lower: self.value_lower,
            value_upper: self.value_upper,
            layer: self.layer.clone(),
            layers: self.layers.clone(),
            state_type: PhantomData,
        }
    }

    /// Set the [`Entity`] field (the subject) of the [`Selector`]
    pub fn of(self, entity: Entity) -> Selector<Constrained> {
        Selector::<Constrained> {
            attribute: self.attribute,
            entity: Some(entity),
            value: self.value,
            entity_prefix: self.entity_prefix,
            attribute_prefix: self.attribute_prefix,
            attribute_name: self.attribute_name,
            name_shape: self.name_shape,
            attribute_range: self.attribute_range,
            value_prefix: self.value_prefix,
            value_lower: self.value_lower,
            value_upper: self.value_upper,
            layer: self.layer.clone(),
            layers: self.layers.clone(),
            state_type: PhantomData,
        }
    }

    /// Set the [`Value`] field (the object) of the [`Selector`]
    pub fn is(self, value: Value) -> Selector<Constrained> {
        Selector::<Constrained> {
            attribute: self.attribute,
            entity: self.entity,
            value: Some(value),
            entity_prefix: self.entity_prefix,
            attribute_prefix: self.attribute_prefix,
            attribute_name: self.attribute_name,
            name_shape: self.name_shape,
            attribute_range: self.attribute_range,
            value_prefix: self.value_prefix,
            value_lower: self.value_lower,
            value_upper: self.value_upper,
            layer: self.layer.clone(),
            layers: self.layers.clone(),
            state_type: PhantomData,
        }
    }

    /// Constrain selected [`Fact`]s to attributes under `domain`
    /// — every attribute of the form `domain/<name>`. Attributes sort
    /// by their raw bytes, so a domain is a contiguous key range (one
    /// prefix scan) and the entries arrive ordered by name: symbol
    /// names lexicographically, fractional positions in list order
    /// (see [`crate::position`]).
    pub fn with_domain(self, domain: &Symbol) -> Selector<Constrained> {
        let selector = self.the_starting_with(format!("{domain}/"));
        // A name recorded before the domain arrived can now be
        // tightened to an exact attribute.
        match selector.attribute_name.clone() {
            Some(name) => selector.with_name(name),
            None => selector,
        }
    }

    /// Filter selected [`Fact`]s to attributes whose name half —
    /// the part after the `/` delimiter — is exactly `name`, in any
    /// domain. A name alone does not describe a contiguous key range,
    /// so it does not constrain the selector; combine it with another
    /// constraint (an entity, or [`Selector::with_domain`],
    /// which tightens the pair to an exact attribute).
    pub fn with_name(mut self, name: impl Into<Name>) -> Selector<State> {
        let name = name.into();
        if self.attribute.is_none()
            && let Some(domain) = self
                .attribute_prefix
                .as_deref()
                .and_then(|prefix| prefix.strip_suffix('/'))
            && let Ok(domain) = Symbol::from_str(domain)
            && let Ok(composed) = Relation::compose(&domain, name.clone())
        {
            // The domain plus an exact name is an exact attribute — a
            // point lookup rather than a domain-wide scan. (A joint
            // form that overbrims the attribute budget cannot name any
            // stored attribute; the filter below then matches nothing,
            // which is the correct empty result.)
            self.attribute = Some(composed);
        }
        self.attribute_name = Some(name);
        self
    }

    /// Constrain selected [`Fact`]s to attributes whose name half
    /// has the given shape: symbol-named dictionary entries or
    /// position-named ordered members. With a whole-domain prefix
    /// (see [`Selector::with_domain`]) the scan narrows to
    /// the matching contiguous half of the domain's range; otherwise
    /// this is a per-entry filter, and like a bare name it does not
    /// by itself constrain the selector.
    pub fn with_name_shape(mut self, shape: NameShape) -> Selector<State> {
        self.name_shape = Some(shape);
        self
    }

    /// Constrain selected [`Fact`]s to attributes whose name begins
    /// with `prefix`. A prefix is a constraint, so the resulting
    /// selector is [`Constrained`]; an exact attribute set via
    /// [`Selector::the`] takes precedence during scans.
    pub fn the_starting_with(self, prefix: impl Into<String>) -> Selector<Constrained> {
        Selector::<Constrained> {
            attribute: self.attribute,
            entity: self.entity,
            value: self.value,
            entity_prefix: self.entity_prefix,
            attribute_prefix: Some(prefix.into()),
            attribute_name: self.attribute_name,
            name_shape: self.name_shape,
            attribute_range: self.attribute_range,
            value_prefix: self.value_prefix,
            value_lower: self.value_lower,
            value_upper: self.value_upper,
            layer: self.layer,
            layers: self.layers,
            state_type: PhantomData,
        }
    }

    /// Constrain selected [`Fact`]s to attributes at or above
    /// `attribute` (`>= attribute`), in the order of their bytes. A bound
    /// is a constraint, so the resulting selector is [`Constrained`].
    /// Beside an exact attribute set via [`Selector::the`], the
    /// exact attribute decides the key range and the bound filters.
    ///
    /// Every index keys the attribute by its raw bytes, so this bounds the
    /// scan's key range from below wherever the attribute leads the key or
    /// follows an exact component. With an entity it bounds the entity
    /// index to the facts of that entity from this attribute on: the
    /// entries of a keyed collection from one key on, since an entry's
    /// attribute is its domain, a `/`, and its key.
    pub fn the_at_least(self, attribute: impl Into<String>) -> Selector<Constrained> {
        self.with_attribute_lower(AttributeBound {
            attribute: attribute.into(),
            inclusive: true,
        })
    }

    /// Constrain selected [`Fact`]s to attributes strictly above
    /// `attribute` (`> attribute`).
    pub fn the_greater_than(self, attribute: impl Into<String>) -> Selector<Constrained> {
        self.with_attribute_lower(AttributeBound {
            attribute: attribute.into(),
            inclusive: false,
        })
    }

    /// Constrain selected [`Fact`]s to attributes at or below
    /// `attribute` (`<= attribute`). Bounds the scan's key range from
    /// above.
    pub fn the_at_most(self, attribute: impl Into<String>) -> Selector<Constrained> {
        self.with_attribute_upper(AttributeBound {
            attribute: attribute.into(),
            inclusive: true,
        })
    }

    /// Constrain selected [`Fact`]s to attributes strictly below
    /// `attribute` (`< attribute`).
    pub fn the_less_than(self, attribute: impl Into<String>) -> Selector<Constrained> {
        self.with_attribute_upper(AttributeBound {
            attribute: attribute.into(),
            inclusive: false,
        })
    }

    fn with_attribute_lower(self, bound: AttributeBound) -> Selector<Constrained> {
        let mut range = self.attribute_range.unwrap_or_default();
        range.lower = Some(bound);
        Selector::<Constrained> {
            attribute: self.attribute,
            entity: self.entity,
            value: self.value,
            entity_prefix: self.entity_prefix,
            attribute_prefix: self.attribute_prefix,
            attribute_name: self.attribute_name,
            name_shape: self.name_shape,
            attribute_range: Some(range),
            value_prefix: self.value_prefix,
            value_lower: self.value_lower,
            value_upper: self.value_upper,
            layer: self.layer,
            layers: self.layers,
            state_type: PhantomData,
        }
    }

    fn with_attribute_upper(self, bound: AttributeBound) -> Selector<Constrained> {
        let mut range = self.attribute_range.unwrap_or_default();
        range.upper = Some(bound);
        Selector::<Constrained> {
            attribute: self.attribute,
            entity: self.entity,
            value: self.value,
            entity_prefix: self.entity_prefix,
            attribute_prefix: self.attribute_prefix,
            attribute_name: self.attribute_name,
            name_shape: self.name_shape,
            attribute_range: Some(range),
            value_prefix: self.value_prefix,
            value_lower: self.value_lower,
            value_upper: self.value_upper,
            layer: self.layer.clone(),
            layers: self.layers.clone(),
            state_type: PhantomData,
        }
    }

    /// Constrain selected [`Fact`]s to entities whose URI begins
    /// with `prefix`. A prefix is a constraint, so the resulting
    /// selector is [`Constrained`]; an exact entity set via
    /// [`Selector::of`] takes precedence during scans.
    pub fn of_starting_with(self, prefix: impl Into<String>) -> Selector<Constrained> {
        Selector::<Constrained> {
            attribute: self.attribute,
            entity: self.entity,
            value: self.value,
            entity_prefix: Some(prefix.into()),
            attribute_prefix: self.attribute_prefix,
            attribute_name: self.attribute_name,
            name_shape: self.name_shape,
            attribute_range: self.attribute_range,
            value_prefix: self.value_prefix,
            value_lower: self.value_lower,
            value_upper: self.value_upper,
            layer: self.layer.clone(),
            layers: self.layers.clone(),
            state_type: PhantomData,
        }
    }

    /// Constrain selected [`Fact`]s to string values beginning with
    /// `prefix`. A prefix is a constraint, so the resulting selector is
    /// [`Constrained`]; an exact value set via [`Selector::is`] takes
    /// precedence during scans.
    ///
    /// The M3 value-in-key format stores the value order-preservingly in the
    /// VAE index, so this narrows the scan to the value sub-range whose keys
    /// begin with `prefix`. A spilled value participates through the leading
    /// bytes its key carries: a probe within that in-key prefix decides from
    /// the key alone, and a longer probe loads the value and post-filters.
    pub fn is_starting_with(self, prefix: impl Into<String>) -> Selector<Constrained> {
        Selector::<Constrained> {
            attribute: self.attribute,
            entity: self.entity,
            value: self.value,
            entity_prefix: self.entity_prefix,
            attribute_prefix: self.attribute_prefix,
            attribute_name: self.attribute_name,
            name_shape: self.name_shape,
            attribute_range: self.attribute_range,
            value_prefix: Some(prefix.into()),
            value_lower: self.value_lower,
            value_upper: self.value_upper,
            layer: self.layer.clone(),
            layers: self.layers.clone(),
            state_type: PhantomData,
        }
    }

    /// Constrain selected [`Fact`]s to values greater than or equal to
    /// `value` (`>= value`). The value sorts order-preservingly in the VAE
    /// index, so this bounds the scan's value sub-range from below.
    pub fn is_at_least(self, value: Value) -> Selector<Constrained> {
        self.with_value_lower(ValueBound {
            value,
            inclusive: true,
            across: false,
            narrowing: false,
            encoded: None,
        })
    }

    /// Constrain selected [`Fact`]s to values strictly greater than
    /// `value` (`> value`).
    pub fn is_greater_than(self, value: Value) -> Selector<Constrained> {
        self.with_value_lower(ValueBound {
            value,
            inclusive: false,
            across: false,
            narrowing: false,
            encoded: None,
        })
    }

    /// Constrain selected [`Fact`]s to values less than or equal to
    /// `value` (`<= value`). Bounds the scan's value sub-range from above.
    pub fn is_at_most(self, value: Value) -> Selector<Constrained> {
        self.with_value_upper(ValueBound {
            value,
            inclusive: true,
            across: false,
            narrowing: false,
            encoded: None,
        })
    }

    /// Constrain selected [`Fact`]s to values strictly less than `value`
    /// (`< value`).
    pub fn is_less_than(self, value: Value) -> Selector<Constrained> {
        self.with_value_upper(ValueBound {
            value,
            inclusive: false,
            across: false,
            narrowing: false,
            encoded: None,
        })
    }

    /// Constrain selected [`Fact`]s to values in the inclusive range
    /// `[lower, upper]`.
    pub fn is_between(self, lower: Value, upper: Value) -> Selector<Constrained> {
        self.is_at_least(lower).is_at_most(upper)
    }

    fn with_value_lower(self, bound: ValueBound) -> Selector<Constrained> {
        Selector::<Constrained> {
            attribute: self.attribute,
            entity: self.entity,
            value: self.value,
            entity_prefix: self.entity_prefix,
            attribute_prefix: self.attribute_prefix,
            attribute_name: self.attribute_name,
            name_shape: self.name_shape,
            attribute_range: self.attribute_range,
            value_prefix: self.value_prefix,
            value_lower: Some(bound),
            value_upper: self.value_upper,
            layer: self.layer.clone(),
            layers: self.layers.clone(),
            state_type: PhantomData,
        }
    }

    fn with_value_upper(self, bound: ValueBound) -> Selector<Constrained> {
        Selector::<Constrained> {
            attribute: self.attribute,
            entity: self.entity,
            value: self.value,
            entity_prefix: self.entity_prefix,
            attribute_prefix: self.attribute_prefix,
            attribute_name: self.attribute_name,
            name_shape: self.name_shape,
            attribute_range: self.attribute_range,
            value_prefix: self.value_prefix,
            value_lower: self.value_lower,
            value_upper: Some(bound),
            layer: self.layer.clone(),
            layers: self.layers.clone(),
            state_type: PhantomData,
        }
    }
}

impl Selector<Constrained> {
    /// Let the value bounds compare every number as it is. Without this a
    /// bound reads each number through the lens its type names before
    /// comparing, as a field declared with that type reads it: an integer
    /// bound `<= 3` admits `3.5`, which it sees as `3`, and a natural bound
    /// never admits `-2`, which it does not see; a float bound sees every
    /// number as it is. With it a natural bound `<= 3` leaves `3.5` out. A
    /// tree that keys every number in one band scans the bounded range of
    /// it; one that keys each type in its own band cannot bound one range
    /// across them, so it scans without the bounds and leaves them to the
    /// caller.
    pub fn across_numbers(mut self) -> Self {
        for bound in [&mut self.value_lower, &mut self.value_upper]
            .into_iter()
            .flatten()
        {
            bound.across = bound.value.data_type().is_number();
        }
        self
    }

    /// Mark each number bound as one that only narrows the scan, for a caller
    /// that filters each row itself. A tree that keys each number type in its
    /// own band scans such a selector without its bounds: the bound's own band
    /// holds only some of the numbers its lens reads, so a range of that band
    /// would lose the rest.
    pub fn narrowing_numbers(mut self) -> Self {
        for bound in [&mut self.value_lower, &mut self.value_upper]
            .into_iter()
            .flatten()
        {
            bound.narrowing = bound.value.data_type().is_number();
        }
        self
    }

    /// This selector as a tree written under `manifest` can scan it: bounds
    /// across number types, and bounds that only narrow the scan, are dropped
    /// where the tree keys each type in its own band.
    pub fn for_manifest(mut self, manifest: &dialog_search_tree::Manifest) -> Self {
        let across = [&self.value_lower, &self.value_upper]
            .into_iter()
            .flatten()
            .any(|bound| bound.across || bound.narrowing);
        if across && manifest.value_encoding != crate::NUMBER_BAND {
            self.value_lower = None;
            self.value_upper = None;
        }
        // In the band an exact number is the range of that one number, read
        // through the lens of its type like any bound: `is(4)` as an integer
        // finds the stored 4, 4.0 and 4.3 (which the lens reads as 4), and
        // `is(4.0)` finds the number 4 alone. The per-type bands key each
        // type apart, so there the exact value stays a key.
        if manifest.value_encoding == crate::NUMBER_BAND
            && self
                .value
                .as_ref()
                .is_some_and(|value| value.data_type().is_number())
            && let Some(value) = self.value.take()
        {
            let bound = ValueBound {
                value,
                inclusive: true,
                across: false,
                narrowing: false,
                encoded: None,
            };
            self.value_lower = Some(bound.clone());
            self.value_upper = Some(bound);
        }
        if manifest.value_encoding == crate::NUMBER_BAND {
            for bound in [&mut self.value_lower, &mut self.value_upper]
                .into_iter()
                .flatten()
                .filter(|bound| bound.value.data_type().is_number())
            {
                bound.encoded = Some(crate::encode_key_value_owned(
                    &bound.value,
                    crate::NUMBER_BAND,
                ));
            }
        }
        self
    }
}

#[cfg(test)]
mod tests {
    use super::Selector;
    use crate::{Entity, Relation, Value};

    /// A selector's cells keep its entity and attribute bounds and
    /// drop its value bounds; a selector bounding only the value has
    /// none.
    #[dialog_common::test]
    fn it_keeps_the_cell_bounds_alone() {
        let the: Relation = "person/name".parse().expect("an attribute");
        let of: Entity = "id:alice".parse().expect("an entity");
        let cells = Selector::new()
            .the(the.clone())
            .of(of.clone())
            .is(Value::String("Alice".into()))
            .cells()
            .expect("bounded cells");
        assert_eq!(cells.attribute(), Some(&the));
        assert_eq!(cells.entity(), Some(&of));
        assert_eq!(cells.value(), None);
        let cells = Selector::new()
            .the_starting_with("person/")
            .is_at_least(Value::UnsignedInt(1))
            .cells()
            .expect("bounded cells");
        assert_eq!(cells.attribute_prefix(), Some("person/"));
        assert_eq!(cells.value(), None);
        assert!(
            Selector::new()
                .is(Value::String("Alice".into()))
                .cells()
                .is_none()
        );
    }
}
